# Batch execution: launch many runs of the same workflow at once.

require "minitest/autorun"
require_relative "support/server"

class BatchTest < Minitest::Test
  include ServerHelpers

  def setup
    @server = start_server
    post_json(@server, "/workflows", {
      source: '(defworkflow square [n] (* n n))'
    })
  end

  def teardown
    stop_server(@server)
  end

  def test_start_batch_returns_one_id_per_item
    res = post_json(@server, "/batches", {
      batch_id:      "squares-1",
      workflow_name: "square",
      items:         [{ n: 2 }, { n: 3 }, { n: 4 }]
    })
    assert_equal "201", res.code
    body = json_body(res)
    assert_equal "squares-1", body["batch_id"]
    assert_equal 3, body["execution_ids"].length
  end

  def test_batch_status_counts_completions
    items = (1..5).map { |n| { n: n } }
    res   = post_json(@server, "/batches", {
      batch_id:      "squares-2",
      workflow_name: "square",
      items:         items
    })
    ids = json_body(res)["execution_ids"]
    ids.each { |id| await_completion(@server, id) }

    status_res = get(@server, "/batches/squares-2")
    assert_equal "200", status_res.code
    s = json_body(status_res)
    assert_equal 5, s["total"]
    assert_equal 5, s["completed"]
    assert_equal 0, s["failed"]
  end

  def test_batch_results_returns_completed_values
    items = [{ n: 3 }, { n: 5 }]
    res   = post_json(@server, "/batches", {
      batch_id:      "squares-3",
      workflow_name: "square",
      items:         items
    })
    ids = json_body(res)["execution_ids"]
    ids.each { |id| await_completion(@server, id) }

    results_res = get(@server, "/batches/squares-3/results")
    assert_equal "200", results_res.code
    results = json_body(results_res)
    assert_equal 2, results.length
    values = results.map { |r| r["result"] }.sort
    assert_equal [9, 25], values
  end
end
