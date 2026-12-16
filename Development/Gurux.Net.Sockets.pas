{ --------------------------------------------------------------------------
  Gurux Ltd

  Copyright (c) Gurux Ltd.

  This file is part of Gurux Device Framework.

  Commit: $Format:%H$
  Date:   $Format:%cI$

  This software is available under either of the following licenses:

  1. GNU General Public License, version 2 only (GPL-2.0-only).
     See the LICENSE file included with this distribution.

  2. A commercial license granted by Gurux Ltd under a separate written
     agreement. Use under this option requires a valid commercial license
     and is governed by the terms of that agreement.

  If you have not obtained a commercial license from Gurux Ltd,
  use of this software is governed by GPL-2.0-only.

  Commercial licensing: https://www.gurux.fi/

  SPDX-License-Identifier: GPL-2.0-only OR LicenseRef-Gurux-Commercial
  -------------------------------------------------------------------------- }

/// Winsock 2 adapter. The media layer retains socket references across concurrent I/O.
unit Gurux.Net.Sockets;

interface

uses SysUtils;

type
  /// Socket failures retain the operating system error code in the diagnostic.
  EGXSocketError = class(EInOutError);

  /// Options copied at open and applied to every accepted TCP socket.
  TGXSocketOptions = record
    /// True for stream sockets.
    Tcp: Boolean;
    /// Select IPv6 instead of IPv4 for name resolution and binding.
    IPv6: Boolean;
    /// Bind locally instead of connecting.
    Server: Boolean;
    /// Enable TCP keepalive probes.
    KeepAlive: Boolean;
    /// Connect and write timeout in milliseconds. Nonpositive waits indefinitely.
    WaitTime: Integer;
    /// Maximum pending connection queue passed to listen.
    Backlog: Integer;
    /// Idle seconds before a probe.
    Idle: Integer;
    /// Seconds between probes.
    Interval: Integer;
    /// Number of probes on systems exposing TCP_KEEPCNT.
    Retries: Integer;
    /// Optional per-endpoint diagnostic language.
    Language: string;
  end;

  /// Internal reference-counted handle. Shutdown interrupts I/O; final release closes it.
  IGXSocket = interface
    /// Borrow the native identifier only for the lifetime of this reference.
    function Handle: NativeUInt;
    /// Stop traffic without allowing premature handle reuse.
    procedure Shutdown;
    /// Return a nonblocking accepted connection or nil if no connection is pending.
    function Accept(out Address: string): IGXSocket;
    /// Receive up to Capacity bytes. -1 indicates a retry and zero means TCP EOF or empty UDP.
    function Read(var Storage: TBytes; out Address: string): Integer;
    /// Serialize a complete stream write or one datagram with an optional server destination.
    procedure Write(const Data: TBytes; const Receiver: string);
  end;

  /// Poll descriptor layout required by WSAPoll on Win32 and Win64.
  TGXPoll = record
    /// Borrowed native socket.
    Handle: NativeUInt;
    /// Requested event bitmask.
    Events: SmallInt;
    /// Returned event bitmask, including close and error notifications.
    Returned: SmallInt;
  end;

  /// Reusable set of descriptors owned by one receiver.
  TGXPollSet = array of TGXPoll;

/// Bind or connect a socket. Port receives the actual local port for servers.
function OpenSocket(const Host: string; var Port: Integer; const Options: TGXSocketOptions): IGXSocket;
/// Wait up to 50 ms for incoming traffic on a nonempty snapshot.
function PollRead(var Items: TGXPollSet; const Language: string): Boolean;
/// Parse an IPv4 or bracketed IPv6 destination and validate its port.
procedure SplitEndpoint(const Address, Language: string; out Host: string; out Port: Integer);

implementation

uses Classes, SyncObjs, {$IFDEF FPC}WinSock{$ELSE}Winapi.WinSock{$ENDIF},
  Gurux.Common.Async, Gurux.Common.Types, Gurux.Net.Messages;

const
  WsLibrary = 'ws2_32.dll';
  InvalidHandle = High(NativeUInt);
  ReadReady = $0100;
  WriteReady = $0010;
  FamilyV6 = 23;
  WouldBlock = 10035;
  TcpIdle = 3;
  TcpCount = 16;
  TcpInterval = 17;

type
  // SOCKADDR_STORAGE. The port occupies bytes 2 and 3 in both address families.
  TAddress = record
    Family, Port: Word;
    Reserved: array[0..123] of Byte;
  end;
  PAddress = ^TAddress;
  PAddressInfo = ^TAddressInfo;
  TAddressInfo = record
    Flags, Family, SocketType, Protocol: Integer;
    AddressLength: NativeUInt;
    CanonicalName: PWideChar;
    Address: PAddress;
    Next: PAddressInfo;
  end;

  TNetworkSocket = class(TInterfacedObject, IGXSocket)
  private
    FHandle: NativeUInt;
    FOptions: TGXSocketOptions;
    FWriter: TCriticalSection;
    FRemote: string;
    procedure Configure;
    procedure Check(Status: Integer; const Operation: string);
    procedure SetOption(Level, Option, Value: Integer; Optional: Boolean = False);
    procedure WaitWrite(Start: UInt64);
    procedure Connect(const Address: TAddress; Size: Integer);
  public
    constructor Create(Value: NativeUInt; const Options: TGXSocketOptions);
    destructor Destroy; override;
    function Handle: NativeUInt;
    procedure Shutdown;
    function Accept(out Address: string): IGXSocket;
    function Read(var Storage: TBytes; out Address: string): Integer;
    procedure Write(const Data: TBytes; const Receiver: string);
  end;

// Explicit pointer-width signatures keep both compiler targets on the Winsock 2 ABI.
function WSNew(Family, Kind, Protocol: Integer): NativeUInt; stdcall; external WsLibrary name 'socket';
function WSFree(S: NativeUInt): Integer; stdcall; external WsLibrary name 'closesocket';
function WSStop(S: NativeUInt; How: Integer): Integer; stdcall; external WsLibrary name 'shutdown';
function WSControl(S: NativeUInt; Cmd: Cardinal; var Arg: Cardinal): Integer; stdcall; external WsLibrary name 'ioctlsocket';
function WSOption(S: NativeUInt; Level, Opt: Integer; var Value: Integer; Size: Integer): Integer; stdcall; external WsLibrary name 'setsockopt';
function WSGet(S: NativeUInt; Level, Opt: Integer; var Value, Size: Integer): Integer; stdcall; external WsLibrary name 'getsockopt';
function WSPoll(var Item: TGXPoll; Count: Cardinal; Timeout: Integer): Integer; stdcall; external WsLibrary name 'WSAPoll';
function WSResolve(Node, Service: PWideChar; var Hints: TAddressInfo; out Info: PAddressInfo): Integer; stdcall; external WsLibrary name 'GetAddrInfoW';
procedure WSRelease(Info: PAddressInfo); stdcall; external WsLibrary name 'FreeAddrInfoW';
function WSName(Addr: PAddress; Size: Integer; Host: PWideChar; HostLen: Cardinal;
  Service: Pointer; ServiceLen: Cardinal; Flags: Integer): Integer; stdcall; external WsLibrary name 'GetNameInfoW';
function WSLocal(S: NativeUInt; var Addr: TAddress; var Size: Integer): Integer; stdcall; external WsLibrary name 'getsockname';
function WSBind(S: NativeUInt; Addr: PAddress; Size: Integer): Integer; stdcall; external WsLibrary name 'bind';
function WSListen(S: NativeUInt; Backlog: Integer): Integer; stdcall; external WsLibrary name 'listen';
function WSAcceptPeer(S: NativeUInt; var Addr: TAddress; var Size: Integer): NativeUInt; stdcall; external WsLibrary name 'accept';
function WSConnectPeer(S: NativeUInt; Addr: PAddress; Size: Integer): Integer; stdcall; external WsLibrary name 'connect';
function WSRead(S: NativeUInt; Data: Pointer; Len, Flags: Integer; var Addr: TAddress;
  var Size: Integer): Integer; stdcall; external WsLibrary name 'recvfrom';
function WSWrite(S: NativeUInt; Data: Pointer; Len, Flags: Integer; Addr: PAddress;
  Size: Integer): Integer; stdcall; external WsLibrary name 'sendto';

procedure Fail(const Operation, Language: string; Code: Integer);
begin
  raise EGXSocketError.CreateFmt(NetMessage(nmSocket, Language), [Operation, Code]);
end;

procedure SplitEndpoint(const Address, Language: string; out Host: string; out Port: Integer);
var
  P: Integer;
begin
  P := LastDelimiter(':', Address);
  Host := Copy(Address, 1, P - 1);
  if (Length(Host) >= 2) and (Host[1] = '[') and (Host[Length(Host)] = ']') then
    Host := Copy(Host, 2, Length(Host) - 2);
  if (Host = '') or not TryStrToInt(Copy(Address, P + 1, MaxInt), Port) or
    (Port < 1) or (Port > 65535) then
    raise EArgumentException.Create(NetMessage(nmDestination, Language));
end;

function Endpoint(var Addr: TAddress; Size: Integer; const Language: string): string;
var
  Host: array[0..127] of WideChar;
  Code: Integer;
begin
  Code := WSName(@Addr, Size, @Host[0], Length(Host), nil, 0, 2);
  if Code <> 0 then
    Fail('GetNameInfoW', Language, Code);
  Result := string(PWideChar(@Host[0]));
  if Addr.Family = FamilyV6 then
    Result := '[' + Result + ']';
  Result := Result + ':' + IntToStr(ntohs(Addr.Port));
end;

procedure Resolve(const Host: string; Port: Integer; const Options: TGXSocketOptions;
  out Addr: TAddress; out Size: Integer);
var
  Hints: TAddressInfo;
  Info: PAddressInfo;
  Node, Service: UnicodeString;
  Code: Integer;
begin
  FillChar(Hints, SizeOf(Hints), 0);
  Hints.Family := AF_INET;
  if Options.IPv6 or (Pos(':', Host) > 0) then
    Hints.Family := FamilyV6;
  if Options.Tcp then
    Hints.SocketType := SOCK_STREAM
  else
    Hints.SocketType := SOCK_DGRAM;
  Node := UnicodeString(Host);
  if Node = '' then
  begin
    if Hints.Family = FamilyV6 then
      Node := '::'
    else
      Node := '0.0.0.0';
  end;
  Service := UnicodeString(IntToStr(Port));
  Code := WSResolve(PWideChar(Node), PWideChar(Service), Hints, Info);
  if Code <> 0 then
    Fail('GetAddrInfoW', Options.Language, Code);
  try
    if (Info = nil) or (Info^.Address = nil) or (Info^.AddressLength < 4) or
      (Info^.AddressLength > SizeOf(Addr)) then
      raise EGXSocketError.Create(NetMessage(nmHost, Options.Language));
    Size := Integer(Info^.AddressLength);
    Move(Info^.Address^, Addr, Size);
  finally
    WSRelease(Info);
  end;
end;

function PollRead(var Items: TGXPollSet; const Language: string): Boolean;
var
  I, N: Integer;
begin
  if Length(Items) = 0 then
    Exit(False);
  for I := 0 to High(Items) do
  begin
    Items[I].Events := ReadReady;
    Items[I].Returned := 0;
  end;
  N := WSPoll(Items[0], Length(Items), 50);
  if N < 0 then
    Fail('WSAPoll', Language, WSAGetLastError);
  Result := N > 0;
end;

constructor TNetworkSocket.Create(Value: NativeUInt; const Options: TGXSocketOptions);
begin
  inherited Create;
  FHandle := Value;
  FOptions := Options;
  FWriter := TCriticalSection.Create;
end;

destructor TNetworkSocket.Destroy;
begin
  if FHandle <> InvalidHandle then
    WSFree(FHandle);
  FWriter.Free;
  inherited Destroy;
end;

function TNetworkSocket.Handle: NativeUInt;
begin
  Result := FHandle;
end;

procedure TNetworkSocket.Shutdown;
begin
  WSStop(FHandle, 2);
end;

procedure TNetworkSocket.Check(Status: Integer; const Operation: string);
begin
  if Status < 0 then
    Fail(Operation, FOptions.Language, WSAGetLastError);
end;

procedure TNetworkSocket.SetOption(Level, Option, Value: Integer; Optional: Boolean);
var
  Code: Integer;
begin
  if WSOption(FHandle, Level, Option, Value, SizeOf(Value)) < 0 then
  begin
    Code := WSAGetLastError;
    if not Optional or (Code <> WSAENOPROTOOPT) then
      Fail('setsockopt', FOptions.Language, Code);
  end;
end;

procedure TNetworkSocket.Configure;
var
  Mode: Cardinal;
begin
  Mode := 1;
  Check(WSControl(FHandle, $8004667E, Mode), 'ioctlsocket');
  if FOptions.Tcp and not FOptions.Server then
  begin
    SetOption(SOL_SOCKET, SO_KEEPALIVE, Ord(FOptions.KeepAlive));
    if FOptions.KeepAlive then
    begin
      SetOption(IPPROTO_TCP, TcpIdle, FOptions.Idle, True);
      SetOption(IPPROTO_TCP, TcpInterval, FOptions.Interval, True);
      SetOption(IPPROTO_TCP, TcpCount, FOptions.Retries, True);
    end;
  end;
end;

procedure TNetworkSocket.WaitWrite(Start: UInt64);
var
  Item: TGXPoll;
  Delay, N, Status, Size: Integer;
begin
  FillChar(Item, SizeOf(Item), 0);
  Item.Handle := FHandle;
  Item.Events := WriteReady;
  Delay := -1;
  if FOptions.WaitTime > 0 then
    Delay := Integer(GXRemaining(Start, FOptions.WaitTime));
  N := WSPoll(Item, 1, Delay);
  Check(N, 'WSAPoll');
  if N = 0 then
    raise EGXTimeoutException.Create(NetMessage(nmTimeout, FOptions.Language));
  Size := SizeOf(Status);
  Check(WSGet(FHandle, SOL_SOCKET, SO_ERROR, Status, Size), 'getsockopt');
  if Status <> 0 then
    Fail('connect/send', FOptions.Language, Status);
  if (Item.Returned and WriteReady) = 0 then
    raise EGXSocketError.Create(NetMessage(nmConnection, FOptions.Language));
end;

procedure TNetworkSocket.Connect(const Address: TAddress; Size: Integer);
var
  Code: Integer;
  Peer: TAddress;
begin
  Peer := Address;
  FRemote := Endpoint(Peer, Size, FOptions.Language);
  if WSConnectPeer(FHandle, @Peer, Size) < 0 then
  begin
    Code := WSAGetLastError;
    if Code <> WouldBlock then
      Fail('connect', FOptions.Language, Code);
    WaitWrite(GXTick);
  end;
end;

function OpenSocket(const Host: string; var Port: Integer; const Options: TGXSocketOptions): IGXSocket;
var
  Sock: TNetworkSocket;
  Addr: TAddress;
  Size, Kind: Integer;
  Value: NativeUInt;
begin
  Resolve(Host, Port, Options, Addr, Size);
  if Options.Tcp then
    Kind := SOCK_STREAM
  else
    Kind := SOCK_DGRAM;
  Value := WSNew(Addr.Family, Kind, 0);
  if Value = InvalidHandle then
    Fail('socket', Options.Language, WSAGetLastError);
  Sock := TNetworkSocket.Create(Value, Options);
  Result := Sock;
  Sock.Configure;
  if Options.Server then
  begin
    Sock.Check(WSBind(Value, @Addr, Size), 'bind');
    Size := SizeOf(Addr);
    Sock.Check(WSLocal(Value, Addr, Size), 'getsockname');
    Port := ntohs(Addr.Port);
    if Options.Tcp then
      Sock.Check(WSListen(Value, Options.Backlog), 'listen');
  end
  else
    Sock.Connect(Addr, Size);
end;

function TNetworkSocket.Accept(out Address: string): IGXSocket;
var
  Peer: TNetworkSocket;
  Addr: TAddress;
  Size, Code: Integer;
  Value: NativeUInt;
begin
  Size := SizeOf(Addr);
  Value := WSAcceptPeer(FHandle, Addr, Size);
  if Value = InvalidHandle then
  begin
    Code := WSAGetLastError;
    if Code = WouldBlock then
      Exit(nil);
    Fail('accept', FOptions.Language, Code);
  end;
  Peer := TNetworkSocket.Create(Value, FOptions);
  Result := Peer;
  Peer.FOptions.Server := False;
  Peer.Configure;
  Address := Endpoint(Addr, Size, FOptions.Language);
  Peer.FRemote := Address;
end;

function TNetworkSocket.Read(var Storage: TBytes; out Address: string): Integer;
var
  Addr: TAddress;
  Size, Code: Integer;
begin
  if Length(Storage) = 0 then
    raise EArgumentException.Create(NetMessage(nmLimits, FOptions.Language));
  Size := SizeOf(Addr);
  Result := WSRead(FHandle, @Storage[0], Length(Storage), 0, Addr, Size);
  if Result < 0 then
  begin
    Code := WSAGetLastError;
    if Code = WouldBlock then
      Exit(-1);
    Fail('recvfrom', FOptions.Language, Code);
  end;
  if FOptions.Tcp then
    Address := FRemote
  else
    Address := Endpoint(Addr, Size, FOptions.Language);
end;

procedure TNetworkSocket.Write(const Data: TBytes; const Receiver: string);
var
  Host: string;
  Addr: TAddress;
  Target: PAddress;
  Port, Size, Offset, N, Code: Integer;
  Start: UInt64;
  Source: Pointer;
  Empty: Byte;
begin
  Target := nil;
  Size := 0;
  if FOptions.Server then
  begin
    SplitEndpoint(Receiver, FOptions.Language, Host, Port);
    Resolve(Host, Port, FOptions, Addr, Size);
    Target := @Addr;
  end;
  {$IFDEF WIN64}
  if Length(Data) > MaxInt then
    raise EArgumentException.Create(NetMessage(nmLimits, FOptions.Language));
  {$ENDIF}
  Offset := 0;
  Empty := 0;
  // A single writer owns an entire frame, including retries after partial sends.
  FWriter.Acquire;
  try
    Start := GXTick;
    repeat
      if Length(Data) = 0 then
        Source := @Empty
      else
        Source := @Data[Offset];
      N := WSWrite(FHandle, Source, Length(Data) - Offset, 0, Target, Size);
      if N < 0 then
      begin
        Code := WSAGetLastError;
        if Code <> WouldBlock then
          Fail('sendto', FOptions.Language, Code);
        WaitWrite(Start);
      end
      else
      begin
        if ((N = 0) and (Offset < Length(Data))) or
          (not FOptions.Tcp and (N <> Length(Data))) then
          raise EGXSocketError.Create(NetMessage(nmConnection, FOptions.Language));
        Inc(Offset, N);
      end;
    until Offset = Length(Data);
  finally
    FWriter.Release;
  end;
end;

procedure InitializeSockets;
var
  Data: TWSAData;
  Code: Integer;
begin
  Code := WSAStartup($0202, Data);
  if Code <> 0 then
    Fail('WSAStartup', '', Code);
end;

initialization
  InitializeSockets;
finalization
  WSACleanup;
end.
