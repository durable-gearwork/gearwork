# Cancellation: workflows that are running or already finished.

require "minitest/autorun"
require_relative "support/server"

class CancellationTest < Minitest::Test
  include ServerHelpers

  def setup
    @server = start_server
  end

  def teardown
    stop_server(@server)
  end

  def test_cancel_a_completed_execution_is_409
    id = submit(@server, "(+ 1 1)")
    await_completion(@server, id)

    res = post_json(@server, "/executions/#{id}/cancel", {})
    assert_equal "409", res.code
  end

  def test_cancel_unknown_execution_is_404
    res = post_json(@server, "/executions/00000000-0000-0000-0000-000000000000/cancel", {})
    assert_equal "404", res.code
  end

  # Submits a sleep-based workflow, cancels it before it finishes, and checks
  # the terminal status is "cancelled".
  def test_cancel_a_running_execution
    # A workflow that sleeps for a long time; we cancel it before it wakes.
    id = submit(@server, "(do (sleep-until :seconds 300) (+ 1 1))")

    # Give the engine a moment to start the run and suspend it.
    sleep 0.3

    res = post_json(@server, "/executions/#{id}/cancel", { reason: "test" })
    assert %w[200 202].include?(res.code), "expected 200 or 202, got #{res.code}: #{res.body}"

    view = await_completion(@server, id)
    assert_equal "cancelled", view["status"]
  end
end
