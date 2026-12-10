ExUnit.start()

ExUnit.configure(exclude: [:python, :python_server_contract, :conformance])

Code.require_file("support/module_echo.ex", __DIR__)
Code.require_file("support/module_mount.ex", __DIR__)
