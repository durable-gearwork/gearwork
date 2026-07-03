# Helpers for spinning up and tearing down the gearwork binary in tests.
#
# Usage:
#   include ServerHelpers
#
#   setup    { @server = start_server }
#   teardown { stop_server(@server) }
#
# Every helper talks to the server purely over HTTP — no Rust library code.

require "net/http"
require "json"
require "tmpdir"
require "fileutils"
require "socket"
require "timeout"

module ServerHelpers
  BINARY = File.expand_path("../../../target/debug/gearwork", __dir__)

  # Finds a free localhost port.
  def free_port
    server = TCPServer.new("127.0.0.1", 0)
    port = server.addr[1]
    server.close
    port
  end

  # Writes a minimal gearwork.toml and returns its path.
  def write_config(dir, data_dir, port, api_token: nil)
    config_path = File.join(dir, "gearwork.toml")
    token_line  = api_token ? "api_token = \"#{api_token}\"\n" : ""
    body = <<~TOML
      data_dir = "#{data_dir}"
      bind_addr = "127.0.0.1:#{port}"
      #{token_line}
      [cache]
      default_ttl_seconds = 3600

      [cache.backend]
      type = "memory"
    TOML
    File.write(config_path, body)
    config_path
  end

  # Starts the binary and blocks until it answers /healthz (or raises on timeout).
  # Returns a hash with :pid, :port, :dir, :data_dir.
  def start_server(api_token: nil)
    dir      = Dir.mktmpdir("gearwork-e2e-")
    data_dir = File.join(dir, "data")
    port     = free_port
    config   = write_config(dir, data_dir, port, api_token: api_token)

    pid = spawn(
      { "RUST_LOG" => "warn" },
      BINARY, "serve", "--config", config,
      [:out, :err] => File::NULL
    )

    wait_until_up("127.0.0.1", port)

    { pid: pid, port: port, dir: dir, data_dir: data_dir, config: config }
  end

  # Sends SIGTERM and waits for a clean exit (up to 15 s), then force-kills.
  def stop_server(server)
    return unless server
    Process.kill("TERM", server[:pid]) rescue nil
    deadline = Time.now + 15
    loop do
      _, status = Process.waitpid2(server[:pid], Process::WNOHANG) rescue break
      break if status
      raise "server did not exit cleanly" if Time.now > deadline
      sleep 0.1
    end
  ensure
    FileUtils.rm_rf(server[:dir]) if server
  end

  # Kills the process immediately without waiting for a clean shutdown.
  def kill_server(server)
    return unless server
    Process.kill("KILL", server[:pid]) rescue nil
    Process.waitpid(server[:pid]) rescue nil
  end

  # Blocks until the server answers any HTTP request on /healthz.
  def wait_until_up(host, port, timeout: 15)
    deadline = Time.now + timeout
    loop do
      begin
        http = Net::HTTP.new(host, port)
        http.open_timeout = 0.5
        http.read_timeout = 0.5
        res = http.get("/healthz")
        return if res.is_a?(Net::HTTPSuccess)
      rescue Errno::ECONNREFUSED, Errno::ECONNRESET, Net::OpenTimeout
        # not up yet
      end
      raise "server on port #{port} did not come up within #{timeout}s" if Time.now > deadline
      sleep 0.1
    end
  end

  # --- HTTP helpers ---

  def base_url(server)
    "http://127.0.0.1:#{server[:port]}"
  end

  def get(server, path, token: nil)
    uri = URI("#{base_url(server)}#{path}")
    req = Net::HTTP::Get.new(uri)
    req["Authorization"] = "Bearer #{token}" if token
    Net::HTTP.start(uri.host, uri.port) { |h| h.request(req) }
  end

  def post_json(server, path, body, token: nil)
    uri = URI("#{base_url(server)}#{path}")
    req = Net::HTTP::Post.new(uri)
    req["Content-Type"] = "application/json"
    req["Authorization"] = "Bearer #{token}" if token
    req.body = body.to_json
    Net::HTTP.start(uri.host, uri.port) { |h| h.request(req) }
  end

  def delete(server, path, token: nil)
    uri = URI("#{base_url(server)}#{path}")
    req = Net::HTTP::Delete.new(uri)
    req["Authorization"] = "Bearer #{token}" if token
    Net::HTTP.start(uri.host, uri.port) { |h| h.request(req) }
  end

  def json_body(response)
    JSON.parse(response.body)
  end

  # Submits raw Trongoscript source and returns the execution_id string.
  def submit(server, source)
    res = post_json(server, "/workflows", { source: source })
    assert res.is_a?(Net::HTTPSuccess), "submit failed (#{res.code}): #{res.body}"
    json_body(res)["execution_id"].tap do |id|
      refute_nil id, "expected execution_id in submit response"
    end
  end

  # Polls until the execution reaches a terminal status. Returns the parsed JSON view.
  def await_completion(server, id, timeout: 15)
    deadline = Time.now + timeout
    loop do
      res = get(server, "/executions/#{id}")
      if res.is_a?(Net::HTTPSuccess)
        view = json_body(res)
        return view if %w[completed failed cancelled].include?(view["status"])
      end
      raise "execution #{id} did not complete within #{timeout}s" if Time.now > deadline
      sleep 0.05
    end
  end
end
