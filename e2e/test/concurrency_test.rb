# Multiple workflows running at the same time on the same server.

require "minitest/autorun"
require_relative "support/server"

class ConcurrencyTest < Minitest::Test
  include ServerHelpers

  def setup
    @server = start_server
  end

  def teardown
    stop_server(@server)
  end

  def test_two_workflows_complete_concurrently
    id_a = submit(@server, "(+ 1 2 3)")
    id_b = submit(@server, '(run-activity :name "gw/echo" :args {:ok true})')

    view_a = await_completion(@server, id_a)
    view_b = await_completion(@server, id_b)

    assert_equal 6,              view_a["result"]
    assert_equal({ "ok" => true }, view_b["result"])
  end

  def test_ten_pure_workflows_all_complete
    ids = 10.times.map { |i| submit(@server, "(* #{i} #{i})") }
    results = ids.map { |id| await_completion(@server, id)["result"] }
    assert_equal (0..9).map { |i| i * i }, results
  end
end
