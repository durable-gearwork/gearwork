# Cron schedule management and manual trigger.

require "minitest/autorun"
require_relative "support/server"

class CronTest < Minitest::Test
  include ServerHelpers

  def setup
    @server = start_server
    # Register the workflow the cron schedules use.
    post_json(@server, "/workflows", {
      source: '(defworkflow ticker [] (run-activity :name "gw/echo" :args {:tick true}))'
    })
  end

  def teardown
    stop_server(@server)
  end

  def test_create_cron_returns_201
    res = post_json(@server, "/crons", {
      name:          "tick-hourly",
      workflow_name: "ticker",
      schedule:      "0 * * * *"
    })
    assert_equal "201", res.code, res.body
    body = json_body(res)
    assert_equal "tick-hourly",  body["name"]
    assert_equal "ticker",       body["workflow_name"]
    assert_equal "0 * * * *",    body["schedule"]
    assert_equal true,           body["enabled"]
  end

  def test_get_cron_returns_definition
    post_json(@server, "/crons", {
      name: "tick-daily", workflow_name: "ticker", schedule: "0 2 * * *"
    })
    res = get(@server, "/crons/tick-daily")
    assert_equal "200", res.code
    assert_equal "tick-daily", json_body(res)["name"]
  end

  def test_list_crons_includes_created_entry
    res = post_json(@server, "/crons", {
      name: "tick-weekly", workflow_name: "ticker", schedule: "0 0 * * 1"
    })
    assert_equal "201", res.code, res.body
    res = get(@server, "/crons")
    assert_equal "200", res.code
    names = json_body(res).map { |c| c["name"] }
    assert_includes names, "tick-weekly"
  end

  def test_delete_cron_removes_it
    post_json(@server, "/crons", {
      name: "tick-to-delete", workflow_name: "ticker", schedule: "0 0 * * *"
    })
    del_res = delete(@server, "/crons/tick-to-delete")
    assert_equal "204", del_res.code

    get_res = get(@server, "/crons/tick-to-delete")
    assert_equal "404", get_res.code
  end

  def test_get_unknown_cron_is_404
    res = get(@server, "/crons/does-not-exist")
    assert_equal "404", res.code
  end

  def test_invalid_cron_expression_is_400
    res = post_json(@server, "/crons", {
      name: "bad", workflow_name: "ticker", schedule: "not-a-cron"
    })
    assert_equal "400", res.code
  end

  def test_manual_trigger_starts_an_execution
    post_json(@server, "/crons", {
      name: "tick-manual", workflow_name: "ticker", schedule: "0 0 * * *"
    })
    res = post_json(@server, "/crons/tick-manual/trigger", {})
    assert_equal "201", res.code
    body = json_body(res)
    assert_equal "tick-manual", body["cron_name"]
    id = body["execution_id"]
    refute_nil id

    view = await_completion(@server, id)
    assert_equal "completed", view["status"]
  end
end
