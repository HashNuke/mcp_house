defmodule McpHouse.ClientSSETest do
  use ExUnit.Case, async: true

  alias McpHouse.Client.SSE

  test "decodes split CRLF frames, comments and multiline data" do
    assert {[], buffer} = SSE.feed("", ": ping\r\n\r\ndata: {\r")
    assert {[], buffer} = SSE.feed(buffer, "\ndata: \"id\":1}\r\n")
    assert {["{\n\"id\":1}"], ""} = SSE.feed(buffer, "\r\n")
  end

  test "accepts CR-only frames and ignores non-data fields" do
    assert {["message"], ""} = SSE.feed("", "id: x\revent: message\rdata: message\r\r")
  end

  test "retains resume fields from frames with or without data" do
    assert {[], buffer} = SSE.frames("", "id: first\r\nretry: 12\r\n")
    assert {[%{id: "first", retry: 12, data: ""}], ""} = SSE.frames(buffer, "data:\r\n\r\n")

    assert {[%{id: "", retry: nil, data: nil}], ""} =
             SSE.frames("", "retry: -8\nid:\n\n")
  end
end
