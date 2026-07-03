# pmap: fan-out dispatch and collection.
#
# These tests exercise the three-cycle pmap pattern from llm-map-reduce:
#   cycle 1 — dispatch a "build-params" activity whose result is the collection
#   cycle 2 — expand pmap over the returned vector; dispatch N activities
#   cycle 3 — pass the collected vector (and a scalar extracted from it) as
#              :args to a downstream "merge" activity
#
# All activities are backed by gw/echo so no external workers are needed.

require "minitest/autorun"
require_relative "support/server"

class PmapTest < Minitest::Test
  include ServerHelpers

  def setup
    @server = start_server
  end

  def teardown
    stop_server(@server)
  end

  # Literal pmap: no prior activity needed, expands in one cycle.
  def test_pmap_over_literal_vector_dispatches_all_items
    src = <<~TRONGO
      (let [results (pmap "gw/echo" [{:v 1} {:v 2} {:v 3}])]
        (count results))
    TRONGO
    id   = submit(@server, src)
    view = await_completion(@server, id, timeout: 15)
    assert_equal "completed", view["status"]
    assert_equal 3, view["result"]
  end

  # pmap over activity result: collection comes from a prior activity (cycle 1
  # dispatches it, cycle 2 expands and dispatches the pmap items).
  def test_pmap_over_activity_result_expands_on_second_cycle
    src = <<~TRONGO
      (let [items   (run-activity :name "gw/echo"
                                  :args {:items [{:v 10} {:v 20}]})
            chunks  (get items :items)
            results (pmap "gw/echo" chunks)]
        (count results))
    TRONGO
    id   = submit(@server, src)
    view = await_completion(@server, id, timeout: 15)
    assert_equal "completed", view["status"]
    assert_equal 2, view["result"]
  end

  # Regression: pmap result (vector) passed as a value inside :args to a
  # downstream activity.  This was the original failure: the engine could not
  # serialize a runtime vector into an activity :args keyword argument.
  def test_pmap_result_vector_passable_as_activity_args
    src = <<~TRONGO
      (let [partials (pmap "gw/echo" [{:n 1} {:n 2} {:n 3}])
            merged   (run-activity :name "gw/echo"
                                   :args {:partials partials})]
        (count (get merged :partials)))
    TRONGO
    id   = submit(@server, src)
    view = await_completion(@server, id, timeout: 15)
    assert_equal "completed", view["status"]
    assert_equal 3, view["result"]
  end

  # Regression: scalar extracted from pmap result via (nth ...) passed as
  # :args.  This is the first-partial failure from llm-map-reduce.
  def test_nth_of_pmap_result_passable_as_activity_args
    src = <<~TRONGO
      (let [partials      (pmap "gw/echo" [{:n 1} {:n 2}])
            first-partial (nth partials 0)
            echoed        (run-activity :name "gw/echo"
                                        :args {:item first-partial})]
        (get echoed :item))
    TRONGO
    id   = submit(@server, src)
    view = await_completion(@server, id, timeout: 15)
    assert_equal "completed", view["status"]
    # gw/echo wraps its input; the returned :item should be the first pmap result
    # which is gw/echo's echo of {:n 1} — i.e. {:n 1}.
    assert_equal({ "n" => 1 }, view["result"])
  end

  # Full three-cycle pattern from llm-map-reduce: activity → pmap → merge
  # activity that receives both the full vector and a scalar from it.
  def test_three_cycle_pmap_pattern
    src = <<~TRONGO
      (let [params  (run-activity :name "gw/echo"
                                  :args {:chunks [{:content "a"} {:content "b"}]})
            chunks  (get params :chunks)

            partials      (pmap "gw/echo" chunks)
            first-partial (nth partials 0)

            merged (run-activity :name "gw/echo"
                                  :args {:partials    partials
                                         :schema_ref  first-partial})]
        (count (get merged :partials)))
    TRONGO
    id   = submit(@server, src)
    view = await_completion(@server, id, timeout: 15)
    assert_equal "completed", view["status"]
    assert_equal 2, view["result"]
  end
end
