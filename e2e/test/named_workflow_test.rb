# Named workflow registration and parameterised runs.

require "minitest/autorun"
require_relative "support/server"

class NamedWorkflowTest < Minitest::Test
  include ServerHelpers

  def setup
    @server = start_server
  end

  def teardown
    stop_server(@server)
  end

  def test_register_returns_workflow_names
    res = post_json(@server, "/workflows", {
      source: '(defworkflow greet [who] (run-activity :name "gw/echo" :args {:hello who}))'
    })
    assert_equal "201", res.code
    assert_equal ["greet"], json_body(res)["registered"]
  end

  def test_run_named_workflow_with_args
    post_json(@server, "/workflows", {
      source: '(defworkflow echo-value [v] (run-activity :name "gw/echo" :args {:val v}))'
    })

    res = post_json(@server, "/workflows/echo-value/runs", { args: { v: 42 } })
    assert_equal "201", res.code
    id = json_body(res)["execution_id"]
    refute_nil id

    view = await_completion(@server, id)
    assert_equal "completed", view["status"]
    assert_equal({ "val" => 42 }, view["result"])
  end

  def test_two_runs_of_the_same_workflow_are_independent
    post_json(@server, "/workflows", {
      source: '(defworkflow greet [who] (run-activity :name "gw/echo" :args {:hello who}))'
    })

    id_ada   = json_body(post_json(@server, "/workflows/greet/runs", { args: { who: "ada" } }))["execution_id"]
    id_grace = json_body(post_json(@server, "/workflows/greet/runs", { args: { who: "grace" } }))["execution_id"]

    view_ada   = await_completion(@server, id_ada)
    view_grace = await_completion(@server, id_grace)

    assert_equal({ "hello" => "ada" },   view_ada["result"])
    assert_equal({ "hello" => "grace" }, view_grace["result"])
  end

  def test_run_unknown_workflow_is_400
    res = post_json(@server, "/workflows/does-not-exist/runs", {})
    assert_equal "400", res.code
  end
end
