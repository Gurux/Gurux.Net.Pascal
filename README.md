# Gurux.Net.Pascal

TCP and UDP clients and servers for Delphi and Free Pascal on Windows. The library uses Winsock 2 and the sibling Gurux.Common.Pascal project. The common library provides receive framing, transactions, worker operations, diagnostics and settings.

## Build

Keep `Gurux.Common.Pascal` and `Gurux.Net.Pascal` under the same directory. Add both Development directories to the Pascal unit path. Free Pascal needs Delphi mode, RTL, FCL-Base, FCL-XML and FCL-JSON. Delphi users can compile the units directly or build GuruxCommon.dpk before GuruxNet.dpk. Rebuild both packages together after changes to the common media base.

## Client

The following example assumes a TCP echo service on the loopback interface. See `Development/EchoClient.dpr` for a complete executable that takes client JSON on standard input and a hexadecimal payload as its argument.

```pascal
program Example;
uses SysUtils, Gurux.Common, Gurux.Common.Async, Gurux.Common.Receive,
  Gurux.Common.Media, Gurux.Net;

var
  Client: IGXNet;
  Gate: TTransactionGate;
  Args: TReceiveParameters;
begin
  Client := TGXNet.Create(ntTCP, '127.0.0.1', 4059);
  Client.Endpoint.WaitTime := 5000;
  Client.Open;
  try
    Args := TReceiveParameters.Create;
    try
      Args.Count := 3;
      Args.WaitTime := 2000;
      Gate := Client.BeginSynchronous;
      try
        Client.Send(TGXCommon.ToBytes('abc'));
        if Client.Receive(Args) then
          WriteLn(TGXCommon.ToHex(Args.Reply, False));
      finally
        Gate.Release;
      end;
    finally
      Args.Free;
    end;
  finally
    Client.Close;
  end;
end.
```

Acquire the gate before sending. A fast reply otherwise goes to event listeners. Set Count, Eop, Patterns or AllData on each receive request. WaitTime on the request is in milliseconds, with 0 for polling and -1 for no deadline. The endpoint WaitTime controls connect and send waits after name resolution. The default is 60000 ms. Zero and -1 disable this socket timeout.

## Server and events

- Create `TGXNet.Create(ntTCP, 0)` or `TGXNet.Create(ntUDP, 0)`. Set `Server.Endpoint.HostName` to a local address before Open, or leave it empty to bind all interfaces. Read `Server.Endpoint.Port` after Open to get the assigned port.
- Use `AddListener` with an implementation of IGXMediaListener. For admission events implement both IGXMediaListener and IGXServerListener on the listener class. Clear Event.Accept to reject a TCP peer. An admission exception also rejects that peer. The server stays open.
- For socket metadata implement IGXNetListener alongside IGXMediaListener. OnNetReceived replaces OnReceived for this subscriber. Socket numbers are borrowed, and should never be closed by listeners. Respond using `Server.Endpoint.Send(Event.Data, Event)` or `Server.Send(Data, Event.SenderInformation)`.
- Each TCP peer has independent framing. GetActiveClients returns a snapshot. Use `Peer := Server.Endpoint.Attach(Event)` to route subsequent traffic to that peer. Acquire the peer transaction gate before issuing requests. A listening TCP socket rejects synchronous reads. DisconnectClient closes one peer. A detached or closed peer cannot reconnect.
- UDP reads preserve datagram boundaries. A short packet returns False with its bytes, even if a later datagram could satisfy Count. Sender keys use host:port or [IPv6]:port.

## Lifecycle

Keep the IGXNet reference alive until Close and all pending operations have finished. Endpoint is borrowed. Configure the transport while closed. Serialize lifecycle changes on the owner thread. A server multiplexes its TCP peers on one receive worker. Callbacks run on the publishing thread. Keep them short and do not wait for another incoming packet inside a callback. Close is safe in a receiver callback. Reopen from the owning thread after that callback returns.

AsAsync exposes OpenAsync, SendAsync, ReceiveAsync, BeginSynchronousAsync and CloseAsync. Each returns a caller-owned TGXOperation. Keep the arguments and media alive, call Await to obtain the result or exception, then Free the operation. Cancel wakes pending reads and transaction waits. A blocking write or connect may need to finish before cancellation completes. Release every successful transaction acquisition in a finally block.

Remote EOF leaves complete replies readable. Explicit Close wakes outstanding readers. Reopening starts a new session with empty buffers and zero byte counters. Close the server before releasing it. Remove retained listeners that hold references back to it.

## Python API mapping

| Python | Pascal |
| --- | --- |
| GXNet(network_type, name, port_no) | TGXNet.Create(ntTCP or ntUDP, Host, PortNo) |
| GXNet(network_type, numeric_port) | TGXNet.Create(NetworkType, ListenPort) |
| NetworkType.UDP / TCP | ntUDP = 0 / ntTCP = 1 |
| host_name, port, protocol, server, use_ipv6 | HostName, Port, Protocol, Server, UseIPv6 |
| max_client_count, listen_backlog, wait_time | MaxClientCount, ListenBacklog, WaitTime |
| enable_tcp_keep_alive | EnableTcpKeepAlive |
| tcp_keep_alive_idle_seconds, tcp_keep_alive_interval_seconds, tcp_keep_alive_retry_count | TcpKeepAliveIdleSeconds, TcpKeepAliveIntervalSeconds, TcpKeepAliveRetryCount |
| IGXServerListener | IGXServerListener.OnClientConnected / OnClientDisconnected |
| get_active_clients, disconnect_client, attach | GetActiveClients, DisconnectClient, Attach |
| settings, json_settings, copy | Settings, JsonSettings, Copy |
| begin_synchronous, as_async | BeginSynchronous, AsAsync |
| localize | Localize on an individual endpoint |

Pascal uses typed overloads and explicit ownership. Python module aliases and deprecated keyword spellings have no Pascal counterpart. XML uses IP and IPv6, JSON uses HostName and UseIPv6. Both formats preserve numeric protocol identifiers and keepalive settings. ListenBacklog is runtime-only. TCP keepalive tuning depends on the Windows socket options available. Diagnostics use English and Finnish resources.

## Verification

Run the following PowerShell commands from Development. The runner compiles with range, overflow and heap checks into a temporary directory. Loopback tests require IPv4 and IPv6. No external server is required.

```powershell
./Tests/Run-Tests.ps1 -TargetCPU x86_64 -Repeat 10
./Tests/Run-Tests.ps1 -TargetCPU i386 -Repeat 10
./Tests/Run-Tests.ps1 -TargetCPU x86_64 -PythonGXCom C:/Projects/Python/GXCom
./Tests/Run-Tests.ps1 -TargetCPU i386 -PythonGXCom C:/Projects/Python/GXCom
```

The optional Python check loads Gurux.Common.Python and GXMedias/Gurux.Net.Python from the given directory. It passes JSON generated by Python to the Pascal client and verifies a 2048-byte binary echo for both protocols and address families. From a configured Delphi environment, run `./Tests/Run-Tests.ps1 -Compiler dcc64.exe`.

## License

GPL-2.0-only or a separate commercial license from Gurux Ltd. See LICENSE and LICENSES/LicenseRef-Gurux-Commercial.

## Publishing

Configure the secrets below before pushing to the default branch `main`.
Every push to main runs the release workflow. The first release is `1.0.0`.
Each push produces at most one release. The highest applicable change
among unreleased non-merge commits determines the version.

- `BREAKING CHANGE:` or `feat!:` increments the major version.
- `feat:` increments the minor version.
- `fix:` and other ordinary commits increment the patch version.
- `docs:` alone skips publication. Conventional scopes are supported.

Use **Actions → Publish Boss and PubPascal** on the default branch for manual
releases. Enter a higher stable version without v or leave it blank for
automatic selection. Allow GitHub Actions to create tags and releases.
After Windows tests pass, the workflow creates a versioned commit for
the Boss tag and GitHub Release. The branch keeps development placeholders.
Install with `boss install github.com/Gurux/Gurux.Net.Pascal`.

Publish Gurux.Common.Pascal first. The workflow tests against its highest stable v tag and pins that exact version in both release manifests. Manual runs can select another published Common version.

For initial registration, restrict the GitHub environment `pubpascal` to
the default branch. Configure these environment secrets using the verified
PubPascal project settings and your confirmed publisher account.

- `PUBPASCAL_SUPABASE_URL` — project URL such as `https://<project-ref>.supabase.co` without a trailing slash
- `PUBPASCAL_SUPABASE_KEY` — publishable key or legacy anon key. Never use a service role key.
- `PUBPASCAL_EMAIL` and `PUBPASCAL_PASSWORD` — publisher email login

Automatic releases submit missing listings for approval. For manual
releases, enable `register_pubpascal` to allow first registration.
Every release records the version, source ZIP and release link for the
authenticated publisher. Existing versions are checked and never overwritten.
This uses Supabase Auth and the packages and package_versions REST tables.
It depends on PubPascal allowing direct Data API access and on its schema.
Portal form validation and curated tabs are separate. If submission fails,
check the dashboard and rerun only failed jobs. The Boss tag already exists.
