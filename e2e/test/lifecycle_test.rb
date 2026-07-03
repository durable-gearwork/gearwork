# Basic workflow lifecycle: submit, complete, and shutdown cleanly.

require "minitest/autorun"
require_relative "support/server"

class LifecycleTest < Minitest::Test
  include ServerHelpers

  def setup
    @server = start_server
  end

  def teardown
    stop_server(@server)
  end

  def test_healthz_returns_ok
    res = get(@server, "/healthz")
    assert_equal "200", res.code
    assert_equal "ok", json_body(res)["status"]
  end

  def test_submit_and_complete_builtin_activity
    id = submit(@server, '(let [x (run-activity :name "gw/echo" :args {:v 7})] (get x :v))')
    view = await_completion(@server, id)
    assert_equal "completed", view["status"]
    assert_equal 7, view["result"]
  end

  def test_pure_expression_completes_without_activities
    id = submit(@server, "(+ 1 2 3)")
    view = await_completion(@server, id)
    assert_equal "completed", view["status"]
    assert_equal 6, view["result"]
  end

  def test_get_execution_returns_404_for_unknown_id
    res = get(@server, "/executions/00000000-0000-0000-0000-000000000000")
    assert_equal "404", res.code
  end

  def test_list_executions_returns_submitted_run
    id = submit(@server, "(+ 10 20)")
    await_completion(@server, id)

    res = get(@server, "/executions")
    assert_equal "200", res.code
    ids = json_body(res)["executions"].map { |e| e["execution_id"] }
    assert_includes ids, id
  end

  def test_list_executions_filters_by_status
    id = submit(@server, "(+ 1 1)")
    await_completion(@server, id)

    res = get(@server, "/executions?status=completed")
    assert_equal "200", res.code
    statuses = json_body(res)["executions"].map { |e| e["status"] }.uniq
    assert_equal ["completed"], statuses
  end

  def test_invalid_status_filter_is_400
    res = get(@server, "/executions?status=exploded")
    assert_equal "400", res.code
  end
end
