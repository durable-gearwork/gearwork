# Crash recovery: a workflow started before a hard kill resumes on restart.

require "minitest/autorun"
require_relative "support/server"

class RecoveryTest < Minitest::Test
  include ServerHelpers

  def test_workflow_resumes_after_hard_kill
    dir      = Dir.mktmpdir("gearwork-recovery-")
    data_dir = File.join(dir, "data")
    port     = free_port
    config   = write_config(dir, data_dir, port)

    # Start server, submit a workflow that sleeps then echoes.
    pid1 = spawn({ "RUST_LOG" => "warn" }, BINARY, "serve", "--config", config,
                 [:out, :err] => File::NULL)
    wait_until_up("127.0.0.1", port)

    server1 = { pid: pid1, port: port, dir: dir, data_dir: data_dir, config: config }
    id = submit(server1, '(do (sleep-until :seconds 1) (run-activity :name "gw/echo" :args {:done true}))')

    # Give it just enough time to persist the initial state, then SIGKILL.
    sleep 0.2
    kill_server(server1)

    # Restart on the same data dir (same config); the workflow must resume.
    pid2 = spawn({ "RUST_LOG" => "warn" }, BINARY, "serve", "--config", config,
                 [:out, :err] => File::NULL)
    wait_until_up("127.0.0.1", port)
    server2 = { pid: pid2, port: port, dir: dir, data_dir: data_dir, config: config }

    view = await_completion(server2, id)
    assert_equal "completed", view["status"]
    assert_equal({ "done" => true }, view["result"])
  ensure
    stop_server(server2) if defined?(server2) && server2
    FileUtils.rm_rf(dir) if dir
  end
end
