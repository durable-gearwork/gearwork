# Bearer-token authentication: guarded and unguarded routes.

require "minitest/autorun"
require_relative "support/server"

class AuthTest < Minitest::Test
  include ServerHelpers

  TOKEN = "super-secret-test-token"

  def setup
    @server = start_server(api_token: TOKEN)
  end

  def teardown
    stop_server(@server)
  end

  def test_healthz_is_always_open
    res = get(@server, "/healthz")
    assert_equal "200", res.code
  end

  def test_protected_route_without_token_is_401
    res = get(@server, "/executions")
    assert_equal "401", res.code
  end

  def test_protected_route_with_wrong_token_is_401
    res = get(@server, "/executions", token: "wrong-token")
    assert_equal "401", res.code
  end

  def test_protected_route_with_correct_token_succeeds
    res = get(@server, "/executions", token: TOKEN)
    assert_equal "200", res.code
  end

  def test_submit_with_correct_token_works
    res = post_json(@server, "/workflows", { source: "(+ 1 2)" }, token: TOKEN)
    assert_equal "201", res.code
    id = json_body(res)["execution_id"]
    refute_nil id
  end
end
