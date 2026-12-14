defmodule Peep.ExecuteTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  require Peep

  alias Telemetry.Metrics

  storages = [
    default: :default,
    striped: :striped,
    per_metric: {CustomStorage, 3},
    batched: {CustomBatchedStorage, []}
  ]

  for {id, storage} <- storages do
    name = :"execute_test_#{id}"
    counted = [:execute_test, id, :counted]
    measured = [:execute_test, id, :measured]

    test "#{inspect(storage)} - an event is recorded as :telemetry.execute/3 records it" do
      tags = [:route]
      counter = Metrics.counter("execute.counter", event_name: unquote(counted), tags: tags)

      [sum, last_value, dist] =
        for metric <- [:sum, :last_value, :distribution] do
          apply(Metrics, metric, [
            "execute.#{metric}",
            [
              event_name: unquote(measured),
              measurement: :value,
              tags: tags,
              reporter_options: [max_value: 100]
            ]
          ])
        end

      metrics = [counter, sum, last_value, dist]
      direct = start_peep!(unquote(name), storage: unquote(storage), metrics: metrics)
      telemetry = Peep.Test.start_peep!(storage: unquote(storage), metrics: metrics)

      assert Peep.execute(unquote(name), unquote(counted), %{}) == :ok
      assert Peep.execute(unquote(name), unquote(counted), %{}, %{route: "/a"}) == :ok
      assert Peep.execute(unquote(name), unquote(measured), %{value: 5}, %{route: "/a"}) == :ok
      assert Peep.execute(unquote(name), unquote(measured), %{value: 7}, %{route: "/a"}) == :ok

      expected = %{
        counter => %{%{} => 1, %{route: "/a"} => 1},
        sum => %{%{route: "/a"} => 12},
        last_value => %{%{route: "/a"} => 7},
        dist => %{%{route: "/a"} => Peep.Test.distribution_series(dist, [5, 7])}
      }

      assert Peep.get_all_metrics(direct) == expected
      assert Peep.get_all_metrics(telemetry) == %{}

      stop_supervised!(direct)
      :telemetry.execute(unquote(counted), %{}, %{})
      :telemetry.execute(unquote(counted), %{}, %{route: "/a"})
      :telemetry.execute(unquote(measured), %{value: 5}, %{route: "/a"})
      :telemetry.execute(unquote(measured), %{value: 7}, %{route: "/a"})

      assert Peep.get_all_metrics(telemetry) == expected
    end
  end

  test "handlers that something else attached to the event are not called" do
    event = [:execute_test, :others]
    counter = Metrics.counter("execute.others", event_name: event)
    name = start_peep!(:execute_test_others, metrics: [counter])

    id = {__MODULE__, make_ref()}
    :ok = :telemetry.attach(id, event, &__MODULE__.forward/4, self())
    on_exit(fn -> :telemetry.detach(id) end)

    Peep.execute(:execute_test_others, [:execute_test, :others], %{})
    refute_received {:event, ^event}

    :telemetry.execute(event, %{}, %{})
    assert_received {:event, ^event}
    assert Peep.get_all_metrics(name) == %{counter => %{%{} => 2}}
  end

  test "the name can be an alias" do
    counter = Metrics.counter("execute.alias", event_name: [:execute_test, :alias])
    name = start_peep!(Peep.ExecuteTest.Aliased, metrics: [counter])

    alias Peep.ExecuteTest.Aliased
    Peep.execute(Aliased, [:execute_test, :alias], %{})

    assert Peep.get_all_metrics(name) == %{counter => %{%{} => 1}}
  end

  test "does nothing without a Peep of that name" do
    assert Peep.execute(:execute_test_none, [:execute_test, :none], %{}, %{a: 1}) == :ok
  end

  test "does nothing for an event that no metric uses" do
    counter = Metrics.counter("execute.used", event_name: [:execute_test, :used])
    name = start_peep!(:execute_test_unused, metrics: [counter])

    assert Peep.execute(:execute_test_unused, [:execute_test, :unused], %{}) == :ok
    assert Peep.get_all_metrics(name) == %{}
  end

  test "does nothing once the Peep has stopped, and works again once it is back" do
    counter = Metrics.counter("execute.stopped", event_name: [:execute_test, :stopped])
    name = start_peep!(:execute_test_stopped, metrics: [counter])
    key = Peep.EventHandler.direct_key(name, [:execute_test, :stopped])

    Peep.execute(:execute_test_stopped, [:execute_test, :stopped], %{})
    assert Peep.get_all_metrics(name) == %{counter => %{%{} => 1}}

    stop_supervised!(name)
    assert :persistent_term.get(key, nil) == nil
    assert Peep.execute(:execute_test_stopped, [:execute_test, :stopped], %{}) == :ok

    start_peep!(:execute_test_stopped, metrics: [counter])
    Peep.execute(:execute_test_stopped, [:execute_test, :stopped], %{})
    assert Peep.get_all_metrics(name) == %{counter => %{%{} => 1}}
  end

  test "a handler that fails is logged and removed, and the caller carries on" do
    event = [:execute_test, :failing]

    counter =
      Metrics.counter("execute.failing",
        event_name: event,
        tags: [:a],
        tag_values: fn %{a: a} -> %{a: 1 / a} end
      )

    name = start_peep!(:execute_test_failing, metrics: [counter])

    log =
      capture_log(fn ->
        assert Peep.execute(:execute_test_failing, [:execute_test, :failing], %{}, %{a: 0}) == :ok
      end)

    assert log =~ "[:execute_test, :failing] has failed and has been removed"
    assert log =~ "ArithmeticError"

    assert capture_log(fn ->
             Peep.execute(:execute_test_failing, [:execute_test, :failing], %{}, %{a: 0})
             Peep.execute(:execute_test_failing, [:execute_test, :failing], %{}, %{a: 2})
           end) == ""

    assert Peep.get_all_metrics(name) == %{}
  end

  test "the name and the event name must be literals" do
    for call <- [
          "name = :execute_test; Peep.execute(name, [:execute_test], %{})",
          "event = [:execute_test]; Peep.execute(:execute_test, event, %{})",
          "part = :execute_test; Peep.execute(:execute_test, [part], %{})",
          "Peep.execute(:execute_test, :execute_test, %{})"
        ] do
      assert_raise ArgumentError, ~r/as literals/, fn ->
        Code.eval_string("require Peep; " <> call)
      end
    end
  end

  def forward(event, _measurements, _metadata, pid), do: send(pid, {:event, event})

  defp start_peep!(name, options) do
    start_supervised!({Peep, Keyword.put(options, :name, name)})
    name
  end
end
