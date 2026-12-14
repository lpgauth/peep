defmodule Peep.EventHandler do
  @moduledoc false

  @compile {:inline, keep?: 3, fetch_measurement: 3}

  import Peep.Persistent, only: [persistent: 1]

  require Logger
  require Peep.Handler.Config
  require Peep.Handler.Metric

  alias Peep.Handler.Config
  alias Peep.Handler.Metric

  def attach(
        persistent(
          name: name,
          events_to_metrics: metrics_by_event,
          storage: {storage_mod, storage}
        )
      ) do
    insert_shape = Peep.Storage.insert_shape(storage_mod)
    handler_fn = handler_fn(insert_shape)

    for {event_name, metrics} <- metrics_by_event do
      handler_id = handler_id(event_name, name)
      config = Config.new(metrics, insert_shape, storage_mod, storage)

      :ok = :telemetry.attach(handler_id, event_name, handler_fn, config)
      :persistent_term.put(direct_key(name, event_name), {handler_fn, config})

      handler_id
    end
  end

  defp handler_fn(:batched), do: &__MODULE__.handle_event_batched/4
  defp handler_fn(:per_metric), do: &__MODULE__.handle_event/4

  def detach(handler_ids) do
    for {_module, peep_name, event_name} = id <- handler_ids do
      :telemetry.detach(id)
      :persistent_term.erase(direct_key(peep_name, event_name))
    end

    :ok
  end

  defp handler_id(event_name, peep_name) do
    {__MODULE__, peep_name, event_name}
  end

  # The persistent term that holds an event's handler and its config for
  # `Peep.execute/4`. It is an atom so that looking it up hashes one word:
  # `:telemetry` looks an event up by its name, a list, which it hashes and
  # compares on every call.
  def direct_key(peep_name, event_name) when is_atom(peep_name) and is_list(event_name) do
    :"#{inspect(__MODULE__)} #{inspect(peep_name)} #{inspect(event_name)}"
  end

  # What `Peep.execute/4` expands to. A handler that fails is logged and
  # removed, as `:telemetry` does with the handlers attached to it.
  def execute(key, measurements, metadata) do
    case :persistent_term.get(key, nil) do
      {handler_fn, config} ->
        try do
          handler_fn.(nil, measurements, metadata, config)
        catch
          kind, reason -> failed(key, kind, reason, __STACKTRACE__)
        end

        :ok

      nil ->
        :ok
    end
  end

  defp failed(key, kind, reason, stacktrace) do
    :persistent_term.erase(key)

    Logger.error(
      "#{key} has failed and has been removed: " <> Exception.format(kind, reason, stacktrace)
    )
  end

  def handle_event(
        _event,
        measurements,
        metadata,
        Config.handler_config(
          metrics: metrics,
          storage: storage,
          resolve: resolve,
          insert: insert_metric,
          tag_fns: tag_fns
        )
      ) do
    resolved = resolve.(storage)
    tag_results = compute_tags(tag_fns, metadata)
    store_metrics(metrics, measurements, metadata, resolved, tag_results, insert_metric)
  end

  def handle_event_batched(
        _event,
        measurements,
        metadata,
        Config.handler_config(
          metrics: metrics,
          batch: batch,
          storage: storage,
          resolve: resolve,
          insert: insert_metrics,
          tag_fns: tag_fns
        )
      ) do
    resolved = resolve.(storage)
    tag_results = compute_tags(tag_fns, metadata)
    insert_metrics.(resolved, tag_results, build_batch(metrics, measurements, metadata, batch))
  end

  defp compute_tags({fn1}, metadata), do: {fn1.(metadata)}
  defp compute_tags({fn1, fn2}, metadata), do: {fn1.(metadata), fn2.(metadata)}

  defp compute_tags({fn1, fn2, fn3}, metadata),
    do: {fn1.(metadata), fn2.(metadata), fn3.(metadata)}

  defp compute_tags(tag_fns, metadata),
    do: compute_tags(tag_fns, metadata, tuple_size(tag_fns) - 1, [])

  defp compute_tags(_tag_fns, _metadata, -1, acc) do
    List.to_tuple(acc)
  end

  defp compute_tags(tag_fns, metadata, idx, acc) do
    compute_tags(tag_fns, metadata, idx - 1, [elem(tag_fns, idx).(metadata) | acc])
  end

  defp store_metrics([], _measurements, _metadata, _data, _tag_results, _insert), do: :ok
  defp build_batch([], _measurements, _metadata, acc), do: acc

  # Order matters; literal :no_keep and :counter clauses must precede the catch-alls.
  clause_order = [
    %{keep?: false, counter?: true},
    %{keep?: false, counter?: false},
    %{keep?: true, counter?: true},
    %{keep?: true, counter?: false}
  ]

  # Dialyzer sees the `if true` and `case 1` the template leaves before the compiler folds them.
  @dialyzer {:no_match, store_metrics: 6, build_batch: 4}

  for %{keep?: keep?, counter?: counter?} <- clause_order do
    type = if counter?, do: :counter, else: quote(do: _)
    keep = if keep?, do: quote(do: var!(keep)), else: :no_keep
    measurement = if counter?, do: quote(do: _), else: quote(do: var!(measurement))

    kept? =
      if keep?,
        do: quote(do: keep?(var!(keep), var!(metadata), var!(measurements))),
        else: true

    value =
      if counter?,
        do: 1,
        else: quote(do: fetch_measurement(var!(measurement), var!(measurements), var!(metadata)))

    defp store_metrics(
           [
             Metric.handler_metric(
               type: unquote(type),
               id: id,
               metric: metric,
               keep: unquote(keep),
               measurement: unquote(measurement),
               tag_idx: tag_idx
             )
             | rest
           ],
           measurements,
           metadata,
           data,
           tag_results,
           insert
         ) do
      if unquote(kept?) do
        case unquote(value) do
          value when is_number(value) ->
            insert.(data, id, metric, value, elem(tag_results, tag_idx))

          _ ->
            nil
        end
      end

      store_metrics(rest, measurements, metadata, data, tag_results, insert)
    end

    defp build_batch(
           [
             Metric.handler_metric(
               type: unquote(type),
               id: id,
               metric: metric,
               keep: unquote(keep),
               measurement: unquote(measurement),
               tag_idx: tag_idx
             )
             | rest
           ],
           measurements,
           metadata,
           acc
         ) do
      acc =
        if unquote(kept?) do
          case unquote(value) do
            value when is_number(value) -> [{id, metric, value, tag_idx} | acc]
            _ -> acc
          end
        else
          acc
        end

      build_batch(rest, measurements, metadata, acc)
    end
  end

  defp keep?(keep, metadata, measurement) when is_function(keep, 2),
    do: keep.(metadata, measurement)

  defp keep?(keep, metadata, _measurement) when is_function(keep, 1), do: keep.(metadata)

  defp fetch_measurement(measurement, measurements, metadata) do
    case measurement do
      nil ->
        nil

      fun when is_function(fun, 1) ->
        fun.(measurements)

      fun when is_function(fun, 2) ->
        fun.(measurements, metadata)

      key ->
        case measurements do
          %{^key => value} -> value
          _ -> 1
        end
    end
  end
end
