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

/// TCP and UDP media for Windows, using the shared Gurux framing and transaction API.
unit Gurux.Net;

interface

uses Classes, SysUtils, SyncObjs, Generics.Collections, Gurux.Common.Types,
  Gurux.Common.Media, Gurux.Common.Receive, Gurux.Common.Settings,
  Gurux.Net.Messages, Gurux.Net.Sockets;

type
  /// Numeric settings identifiers compatible with Gurux.Net.Python and .NET.
  TNetworkType = (ntUDP = 0, ntTCP = 1);

  /// Stable snapshot of peer keys. IPv6 addresses use [address]:port.
  TGXClientAddresses = array of string;

  /// Server connection event. The native handle is diagnostic and borrowed.
  TGXNetConnectionEventArgs = record
    /// Peer key suitable for Attach and DisconnectClient.
    Info: string;
    /// Set False during admission to refuse this connection.
    Accept: Boolean;
    /// Native socket number. Do not close it or retain it for I/O.
    Socket: NativeUInt;
    /// Address alias shared with receive notifications.
    property SenderInformation: string read Info write Info;
  end;

  /// Socket-aware receive callback arguments.
  TGXNetReceiveEventArgs = record
    /// Managed payload including any matched delimiter.
    Data: TBytes;
    /// Address suitable for a server reply.
    SenderInformation: string;
    /// Borrowed native socket for the duration of this callback only.
    Socket: NativeUInt;
  end;

  /// Optional server subscription. Register through AddListener.
  IGXServerListener = interface(IGXMediaListener)
    ['{198D8358-59AB-42E8-852B-E48251488B12}']
    /// Runs on the receive worker before reading this peer. Exceptions reject admission.
    procedure OnClientConnected(Sender: TObject; var Event: TGXNetConnectionEventArgs);
    /// The peer has already been removed from the active list.
    procedure OnClientDisconnected(Sender: TObject; const Event: TGXNetConnectionEventArgs);
  end;

  /// Optional replacement for OnReceived when the native socket is needed.
  IGXNetListener = interface(IGXMediaListener)
    ['{FFAB870A-F06E-4ABA-8941-60F88964FAFA}']
    /// Runs on the receiver thread. Do not block waiting for more data here.
    procedure OnNetReceived(Sender: TObject; const Event: TGXNetReceiveEventArgs);
  end;

  TGXNet = class;

  /// Retains an endpoint through callbacks, attached peer use and worker operations.
  IGXNet = interface(IGXMedia)
    ['{E549F41D-1C5D-4D26-846F-54144E2B8F44}']
    /// Borrow network-specific operations while this interface remains alive.
    function Endpoint: TGXNet;
  end;

  /// A client, listening server or attached TCP peer. Configure while closed.
  /// Keep an IGXNet alive through Close and all pending asynchronous calls.
  TGXNet = class(TGXMediaBase, IGXNet)
  private
    FGuard: TCriticalSection;
    FWorker: TThread;
    FSocket: IGXSocket;
    FClients: TList<IGXNet>;
    FParent: TGXNet;
    FKey, FHost, FLanguage: string;
    FProtocol: TNetworkType;
    FPort, FWaitTime, FMaxClients, FBacklog, FIdle, FInterval, FRetries: Integer;
    FServer, FIPv6, FKeepAlive, FAttached, FChild, FClosing, FOpening: Boolean;
    FPackets: TGXSynchronousMediaBase;
    procedure Initialize;
    procedure RequireClosed;
    procedure SetHost(const Value: string);
    procedure SetPort(Value: Integer);
    procedure SetProtocol(Value: TNetworkType);
    procedure SetServer(Value: Boolean);
    function SocketRef: IGXSocket;
    function FindPeer(const Address: string): IGXNet;
    function NotifyPeer(const Address: string; Handle: NativeUInt; Connected: Boolean): Boolean;
    procedure RemovePeer(Child: TGXNet; Handle: NativeUInt);
    procedure AcceptPeer(const Listener: IGXSocket);
    procedure ReadPeer(const Sock: IGXSocket; var Storage: TBytes);
    procedure Run;
    procedure Stop(Finished: Boolean);
    procedure JoinWorker;
    function Msg(Id: TGXNetMessage): string;
  protected
    /// Encode the Python-compatible XML or JSON field names and scalar types.
    procedure WriteSettings(Fields: TGXSettings; Xml: Boolean); override;
    /// Parse all fields before modifying the closed transport.
    procedure ApplySettings(Fields: TGXSettings); override;
    /// A listening TCP socket cannot provide an unambiguous reply stream.
    procedure CheckReceive; override;
    /// Dispatch a framed packet, supporting optional socket-aware listeners.
    procedure DeliverPacket(const Data: TBytes; const Sender: string); override;
  public
    /// Create a client. Supply a host and nonzero port before calling Open.
    constructor Create(NetworkType: TNetworkType = ntTCP; const Host: string = '';
      PortNo: Integer = 0); overload;
    /// Create a server. Zero asks the operating system for an available port.
    constructor Create(NetworkType: TNetworkType; ListenPort: Integer); overload;
    /// Close outstanding sockets and join the receiver before freeing buffers.
    destructor Destroy; override;
    /// Return this object without transferring ownership.
    function Endpoint: TGXNet;
    /// Select a diagnostic language for this endpoint. Empty uses the environment.
    procedure Localize(const Language: string);
    /// Return all invalid endpoint and keepalive fields in validation order.
    function GetValidationErrors: TGXValidationErrors; override;
    /// Configured host and port separated by a colon.
    function GetName: string; override;
    /// XML wrapper identifier, Net.
    function GetMediaType: string; override;
    /// Format the protocol, role and endpoint for display.
    function ToString: string; override;
    /// Bind or connect and start one receiver. Serialize Open and Close on the owner thread.
    procedure Open; override;
    /// True while the socket belongs to the current session.
    function IsOpen: Boolean; override;
    /// Shut down this connection and its peers. Safe from a receive callback.
    procedure Close; override;
    /// Drop incomplete event packets from all peers when the delimiter changes.
    procedure SetEop(const Value: TBytes); override;
    /// Send a complete payload. Servers require a peer address.
    procedure Send(const Data: TBytes; const Receiver: string = ''); overload; override;
    /// Reply to the sender of a common receive event.
    procedure Send(const Data: TBytes; const Receiver: TReceiveEventArgs); overload;
    /// Reply to a socket-aware event using its address.
    procedure Send(const Data: TBytes; const Receiver: TGXNetReceiveEventArgs); overload;
    /// Return a thread-safe copy of accepted TCP peer addresses.
    function GetActiveClients: TGXClientAddresses;
    /// Close a connected TCP peer. Unknown addresses are ignored.
    procedure DisconnectClient(const Address: string);
    /// Route future data to the returned peer. Hold its reference until all reads finish.
    function Attach(const Address: string): IGXNet; overload;
    /// Attach directly from the admission callback.
    function Attach(const Event: TGXNetConnectionEventArgs): IGXNet; overload;
    /// Attach the sender of an ordinary receive notification.
    function Attach(const Event: TReceiveEventArgs): IGXNet; overload;
    /// Attach the sender of a socket-aware receive notification.
    function Attach(const Event: TGXNetReceiveEventArgs): IGXNet; overload;
    /// Remote hostname or local bind address. Empty binds all interfaces on a server.
    property HostName: string read FHost write SetHost;
    /// TCP streams or UDP datagrams.
    property Protocol: TNetworkType read FProtocol write SetProtocol;
    /// Configured port or the actual assigned server port after Open.
    property Port: Integer read FPort write SetPort;
    /// Bind locally and accept traffic instead of connecting.
    property Server: Boolean read FServer write SetServer;
    /// Prefer IPv6. An IPv6 literal also selects IPv6 automatically.
    property UseIPv6: Boolean read FIPv6 write FIPv6;
    /// Connect and write timeout in milliseconds. Nonpositive disables the timeout.
    property WaitTime: Integer read FWaitTime write FWaitTime;
    /// Maximum simultaneous TCP clients. Zero disables the limit.
    property MaxClientCount: Integer read FMaxClients write FMaxClients;
    /// Pending connection backlog. This runtime setting is not serialized.
    property ListenBacklog: Integer read FBacklog write FBacklog;
    /// Request TCP keepalive probes on connected sockets.
    property EnableTcpKeepAlive: Boolean read FKeepAlive write FKeepAlive;
    /// Seconds of inactivity before the first keepalive probe.
    property TcpKeepAliveIdleSeconds: Integer read FIdle write FIdle;
    /// Seconds between unanswered probes.
    property TcpKeepAliveIntervalSeconds: Integer read FInterval write FInterval;
    /// Maximum keepalive retries where supported by the host.
    property TcpKeepAliveRetryCount: Integer read FRetries write FRetries;
  end;

implementation

uses Gurux.Common;

type
  TNetWorker = class(TThread)
  private
    FOwner: TGXNet;
  protected
    procedure Execute; override;
  public
    constructor Create(Owner: TGXNet);
  end;

constructor TNetWorker.Create(Owner: TGXNet);
begin
  inherited Create(True);
  FOwner := Owner;
end;

procedure TNetWorker.Execute;
begin
  if not Terminated then
    FOwner.Run;
end;

procedure TGXNet.Initialize;
begin
  FGuard := TCriticalSection.Create;
  FClients := TList<IGXNet>.Create;
  FPackets := TGXSynchronousMediaBase.Create;
  FWaitTime := 60000;
  FBacklog := 128;
  FKeepAlive := True;
  FIdle := 60;
  FInterval := 10;
  FRetries := 3;
end;

constructor TGXNet.Create(NetworkType: TNetworkType; const Host: string; PortNo: Integer);
begin
  inherited Create;
  Initialize;
  FProtocol := NetworkType;
  FHost := Host;
  FPort := PortNo;
end;

constructor TGXNet.Create(NetworkType: TNetworkType; ListenPort: Integer);
begin
  inherited Create;
  Initialize;
  FProtocol := NetworkType;
  FServer := True;
  FPort := ListenPort;
end;

destructor TGXNet.Destroy;
begin
  if Assigned(FGuard) then
    Close;
  FClients.Free;
  FPackets.Free;
  FGuard.Free;
  inherited Destroy;
end;

function TGXNet.Endpoint: TGXNet;
begin
  Result := Self;
end;

procedure TGXNet.Localize(const Language: string);
begin
  FLanguage := Language;
end;

function TGXNet.Msg(Id: TGXNetMessage): string;
begin
  Result := NetMessage(Id, FLanguage);
end;

procedure TGXNet.RequireClosed;
begin
  if IsOpen then
    raise EInvalidOp.Create(Msg(nmClosed));
end;

procedure TGXNet.SetHost(const Value: string);
begin
  if FHost <> Value then
  begin
    RequireClosed;
    FHost := Value;
    Changed('hostName');
  end;
end;

procedure TGXNet.SetProtocol(Value: TNetworkType);
begin
  if FProtocol <> Value then
  begin
    RequireClosed;
    FProtocol := Value;
    Changed('protocol');
  end;
end;

procedure TGXNet.SetPort(Value: Integer);
begin
  if FPort <> Value then
  begin
    RequireClosed;
    FPort := Value;
    Changed('port');
  end;
end;

procedure TGXNet.SetServer(Value: Boolean);
begin
  RequireClosed;
  FServer := Value;
end;

function TGXNet.GetName: string;
begin
  Result := FHost + ':' + IntToStr(FPort);
end;

function TGXNet.GetMediaType: string;
begin
  Result := 'Net';
end;

function TGXNet.ToString: string;
begin
  if FProtocol = ntTCP then
    Result := 'TCP '
  else
    Result := 'UDP ';
  if FServer then
    Result := Result + Msg(nmServer) + ' ';
  Result := Result + GetName;
end;

function TGXNet.GetValidationErrors: TGXValidationErrors;
var
  Errors: TGXValidationErrors;

  procedure Add(const Field, Code: string; Id: TGXNetMessage);
  var
    N: Integer;
  begin
    N := Length(Errors);
    SetLength(Errors, N + 1);
    Errors[N].PropertyName := Field;
    Errors[N].Code := Code;
    Errors[N].Message := Msg(Id);
  end;

begin
  Errors := nil;
  if (FPort < 0) or (FPort > 65535) or ((FPort = 0) and not FServer) then
    Add('Port', 'OutOfRange', nmPort);
  if not FServer and (Trim(FHost) = '') then
    Add('HostName', 'Required', nmHost);
  if not (FProtocol in [ntUDP, ntTCP]) then
    Add('Protocol', 'InvalidValue', nmProtocol);
  if FMaxClients < 0 then
    Add('MaxClientCount', 'OutOfRange', nmLimits);
  if FBacklog < 0 then
    Add('ListenBacklog', 'OutOfRange', nmLimits);
  if FWaitTime < -1 then
    Add('WaitTime', 'OutOfRange', nmLimits);
  if FIdle <= 0 then
    Add('TcpKeepAliveIdleSeconds', 'OutOfRange', nmKeepAlive);
  if FInterval <= 0 then
    Add('TcpKeepAliveIntervalSeconds', 'OutOfRange', nmKeepAlive);
  if FRetries <= 0 then
    Add('TcpKeepAliveRetryCount', 'OutOfRange', nmKeepAlive);
  Result := Errors;
end;

procedure TGXNet.WriteSettings(Fields: TGXSettings; Xml: Boolean);
begin
  if Xml then
    Fields.SetText('IP', FHost)
  else
    Fields.SetText('HostName', FHost);
  Fields.SetInteger('Port', FPort);
  Fields.SetInteger('Protocol', Ord(FProtocol));
  if Xml then
  begin
    Fields.SetInteger('Server', Ord(FServer));
    Fields.SetInteger('IPv6', Ord(FIPv6));
  end
  else
  begin
    Fields.SetBoolean('Server', FServer);
    Fields.SetBoolean('UseIPv6', FIPv6);
  end;
  Fields.SetInteger('MaxClientCount', FMaxClients);
  Fields.SetInteger('WaitTime', FWaitTime);
  if Xml then
    Fields.SetText('EnableTcpKeepAlive', LowerCase(BoolToStr(FKeepAlive, True)))
  else
    Fields.SetBoolean('EnableTcpKeepAlive', FKeepAlive);
  Fields.SetInteger('TcpKeepAliveIdleSeconds', FIdle);
  Fields.SetInteger('TcpKeepAliveIntervalSeconds', FInterval);
  Fields.SetInteger('TcpKeepAliveRetryCount', FRetries);
end;

procedure TGXNet.ApplySettings(Fields: TGXSettings);
var
  Value, Host: string;
  Kind: TNetworkType;
  Config: TGXSocketOptions;
  PortNo, MaxClients: Integer;

  function Number(const Field: string; Default: Integer): Integer;
  var
    N: Int64;
  begin
    N := Fields.GetInteger(Field, Default);
    if (N < Low(Integer)) or (N > High(Integer)) then
      raise EConvertError.Create(Msg(nmLimits));
    Result := Integer(N);
  end;

begin
  RequireClosed;
  Value := UpperCase(Fields.GetText('Protocol', '1'));
  if (Value = 'TCP') or (Value = '1') then
    Kind := ntTCP
  else if (Value = 'UDP') or (Value = '0') then
    Kind := ntUDP
  else
    raise EConvertError.Create(Msg(nmProtocol));
  Host := Fields.GetText('IP', Fields.GetText('HostName'));
  PortNo := Number('Port', 0);
  MaxClients := Number('MaxClientCount', 0);
  Config.Server := Fields.GetBoolean('Server');
  Config.IPv6 := Fields.GetBoolean('IPv6', Fields.GetBoolean('UseIPv6'));
  Config.WaitTime := Number('WaitTime', 60000);
  Config.KeepAlive := Fields.GetBoolean('EnableTcpKeepAlive', True);
  Config.Idle := Number('TcpKeepAliveIdleSeconds', 60);
  Config.Interval := Number('TcpKeepAliveIntervalSeconds', 10);
  Config.Retries := Number('TcpKeepAliveRetryCount', 3);
  FHost := Host;
  FPort := PortNo;
  FMaxClients := MaxClients;
  FProtocol := Kind;
  FServer := Config.Server;
  FIPv6 := Config.IPv6;
  FWaitTime := Config.WaitTime;
  FKeepAlive := Config.KeepAlive;
  FIdle := Config.Idle;
  FInterval := Config.Interval;
  FRetries := Config.Retries;
end;

function TGXNet.SocketRef: IGXSocket;
begin
  FGuard.Acquire;
  try
    Result := FSocket;
  finally
    FGuard.Release;
  end;
end;

function TGXNet.IsOpen: Boolean;
begin
  Result := SocketRef <> nil;
end;

procedure TGXNet.SetEop(const Value: TBytes);
var
  I: Integer;
begin
  inherited SetEop(Value);
  FGuard.Acquire;
  try
    for I := 0 to FClients.Count - 1 do
      FClients[I].Endpoint.FPackets.Reset;
  finally
    FGuard.Release;
  end;
end;

procedure TGXNet.CheckReceive;
begin
  if FServer and (FProtocol = ntTCP) then
    raise EInvalidOp.Create(Msg(nmAttach));
end;

function TGXNet.FindPeer(const Address: string): IGXNet;
var
  I: Integer;
begin
  Result := nil;
  FGuard.Acquire;
  try
    for I := 0 to FClients.Count - 1 do
      if FClients[I].Endpoint.FKey = Address then
        Exit(FClients[I]);
  finally
    FGuard.Release;
  end;
end;

function TGXNet.GetActiveClients: TGXClientAddresses;
var
  I: Integer;
begin
  Result := nil;
  FGuard.Acquire;
  try
    SetLength(Result, FClients.Count);
    for I := 0 to FClients.Count - 1 do
      Result[I] := FClients[I].Endpoint.FKey;
  finally
    FGuard.Release;
  end;
end;

procedure TGXNet.DisconnectClient(const Address: string);
var
  Peer: IGXNet;
begin
  Peer := FindPeer(Address);
  if Peer <> nil then
    Peer.Close;
end;

function TGXNet.Attach(const Address: string): IGXNet;
var
  Child: TGXNet;
begin
  Result := FindPeer(Address);
  if Result = nil then
    raise EArgumentException.Create(Msg(nmPeer));
  Child := Result.Endpoint;
  Child.FGuard.Acquire;
  try
    if Child.FSocket = nil then
      raise EArgumentException.Create(Msg(nmPeer));
    if not Child.FAttached then
    begin
      Child.Eop := Eop;
      Child.Trace := Trace;
      Child.FAttached := True;
    end;
  finally
    Child.FGuard.Release;
  end;
end;

function TGXNet.Attach(const Event: TGXNetConnectionEventArgs): IGXNet;
begin
  Result := Attach(Event.Info);
end;

function TGXNet.Attach(const Event: TReceiveEventArgs): IGXNet;
begin
  Result := Attach(Event.SenderInformation);
end;

function TGXNet.Attach(const Event: TGXNetReceiveEventArgs): IGXNet;
begin
  Result := Attach(Event.SenderInformation);
end;

function TGXNet.NotifyPeer(const Address: string; Handle: NativeUInt; Connected: Boolean): Boolean;
var
  Subscriber: IGXMediaListener;
  Listener: IGXServerListener;
  Event: TGXNetConnectionEventArgs;
begin
  Event.Info := Address;
  Event.Socket := Handle;
  Event.Accept := True;
  Result := True;
  for Subscriber in Listeners do
  begin
    if Supports(Subscriber, IGXServerListener, Listener) then
    begin
      try
        if Connected then
          Listener.OnClientConnected(Self, Event)
        else
          Listener.OnClientDisconnected(Self, Event);
        Result := Result and Event.Accept;
      except
        // Fail closed on admission errors without terminating the listening socket.
        Result := False;
      end;
    end;
  end;
end;

procedure TGXNet.DeliverPacket(const Data: TBytes; const Sender: string);
var
  Subscriber: IGXMediaListener;
  Listener: IGXNetListener;
  Peer: IGXNet;
  Sock: IGXSocket;
  Event: TGXNetReceiveEventArgs;
  Args: TReceiveEventArgs;
begin
  if FServer and (FProtocol = ntTCP) then
  begin
    Peer := FindPeer(Sender);
    if Peer = nil then
      Exit;
    Sock := Peer.Endpoint.SocketRef;
  end
  else
    Sock := SocketRef;
  if Sock = nil then
    Exit;
  Event.Socket := Sock.Handle;
  Event.SenderInformation := Sender;
  Event.Data := TGXCommon.ToBytes(Data);
  Args.Data := Event.Data;
  Args.SenderInformation := Sender;
  for Subscriber in Listeners do
  begin
    try
      if Supports(Subscriber, IGXNetListener, Listener) then
        Listener.OnNetReceived(Self, Event)
      else
        Subscriber.OnReceived(Self, Args);
    except
      // Isolate independent subscriptions as in TGXMediaBase.
    end;
  end;
end;

procedure TGXNet.RemovePeer(Child: TGXNet; Handle: NativeUInt);
var
  I: Integer;
  Removed: Boolean;
begin
  Removed := False;
  FGuard.Acquire;
  try
    for I := FClients.Count - 1 downto 0 do
      if FClients[I].Endpoint = Child then
      begin
        FClients.Delete(I);
        Removed := True;
        Break;
      end;
  finally
    FGuard.Release;
  end;
  if Removed then
    NotifyPeer(Child.FKey, Handle, False);
end;

procedure TGXNet.AcceptPeer(const Listener: IGXSocket);
var
  Connection: IGXSocket;
  Address, Host: string;
  PortNo: Integer;
  Child: TGXNet;
  Peer: IGXNet;
begin
  Connection := Listener.Accept(Address);
  if Connection = nil then
    Exit;
  SplitEndpoint(Address, FLanguage, Host, PortNo);
  Child := TGXNet.Create(ntTCP, Host, PortNo);
  Peer := Child;
  Child.FLanguage := FLanguage;
  Child.FChild := True;
  Child.FKey := Address;
  Child.StartSession;
  FGuard.Acquire;
  try
    if (FSocket <> Listener) or ((FMaxClients > 0) and (FClients.Count >= FMaxClients)) then
      Exit;
    FClients.Add(Peer);
    Child.FParent := Self;
    Child.FSocket := Connection;
  finally
    FGuard.Release;
  end;
  if not NotifyPeer(Address, Connection.Handle, True) then
    Peer.Close;
end;

procedure TGXNet.ReadPeer(const Sock: IGXSocket; var Storage: TBytes);
var
  Address: string;
  N: Integer;
  Data: TBytes;
  Parent: TGXNet;
  Attached: Boolean;
begin
  N := Sock.Read(Storage, Address);
  if N < 0 then
    Exit;
  if (N = 0) and (FProtocol = ntTCP) then
  begin
    Stop(True);
    Exit;
  end;
  FGuard.Acquire;
  try
    if Sock <> FSocket then
      Exit;
    Parent := FParent;
    Attached := FAttached;
  finally
    FGuard.Release;
  end;
  Data := System.Copy(Storage, 0, N);
  if (Parent <> nil) and not Attached then
    Parent.Publish(Data, Address, FPackets)
  else
  begin
    if Parent <> nil then
      Parent.CountReceived(N);
    if FProtocol = ntUDP then
    begin
      FPackets.Reset;
      Publish(Data, Address, FPackets);
    end
    else
      Publish(Data, Address);
  end;
end;

procedure TGXNet.Send(const Data: TBytes; const Receiver: string);
var
  Sock: IGXSocket;
  Peer: IGXNet;
  Parent: TGXNet;
begin
  Sock := SocketRef;
  if Sock = nil then
    raise EGXSocketError.Create(Msg(nmConnection));
  if FServer and (Receiver = '') then
    raise EArgumentException.Create(Msg(nmDestination));
  if FServer and (FProtocol = ntTCP) then
  begin
    Peer := FindPeer(Receiver);
    if Peer = nil then
      raise EArgumentException.Create(Msg(nmPeer));
    Peer.Send(Data);
    Exit;
  end;
  Sock.Write(Data, Receiver);
  FGuard.Acquire;
  try
    if Sock <> FSocket then
      Exit;
    Parent := FParent;
  finally
    FGuard.Release;
  end;
  SentData(Data);
  if Parent <> nil then
    Parent.SentData(Data);
end;

procedure TGXNet.Send(const Data: TBytes; const Receiver: TReceiveEventArgs);
begin
  Send(Data, Receiver.SenderInformation);
end;

procedure TGXNet.Send(const Data: TBytes; const Receiver: TGXNetReceiveEventArgs);
begin
  Send(Data, Receiver.SenderInformation);
end;

procedure TGXNet.Run;
var
  Poll: TGXPollSet;
  Peers: array of IGXNet;
  Sockets: array of IGXSocket;
  Storage: TBytes;
  I, N: Integer;
  Target, Reporter: TGXNet;
  Listening: Boolean;
begin
  try
    try
      SetLength(Storage, 65536);
      Listening := FServer and (FProtocol = ntTCP);
      while IsOpen do
      begin
        // Snapshot membership before polling. Retained sockets prevent handle reuse.
        FGuard.Acquire;
        try
          N := FClients.Count;
          SetLength(Peers, N);
          for I := 0 to N - 1 do
            Peers[I] := FClients[I];
        finally
          FGuard.Release;
        end;
        SetLength(Sockets, N + 1);
        SetLength(Poll, N + 1);
        Sockets[0] := SocketRef;
        if Sockets[0] = nil then
          Break;
        Poll[0].Handle := Sockets[0].Handle;
        for I := 1 to N do
        begin
          Sockets[I] := Peers[I - 1].Endpoint.SocketRef;
          if Sockets[I] <> nil then
            Poll[I].Handle := Sockets[I].Handle
          else
            Poll[I].Handle := High(NativeUInt);
        end;
        if not PollRead(Poll, FLanguage) then
          Continue;
        for I := 0 to N do
        begin
          if not IsOpen then
            Break;
          if (Poll[I].Returned = 0) or (Sockets[I] = nil) then
            Continue;
          Target := Self;
          if I > 0 then
            Target := Peers[I - 1].Endpoint;
          if Target.SocketRef <> Sockets[I] then
            Continue;
          try
            if Listening and (I = 0) then
              AcceptPeer(Sockets[I])
            else
              Target.ReadPeer(Sockets[I], Storage);
          except
            on E: Exception do
            begin
              if not Target.IsOpen then
                Continue;
              if not Listening then
                raise;
              Reporter := Self;
              if I > 0 then
              begin
                Target.Buffer.SetException(E);
                if Target.FAttached then
                  Reporter := Target;
              end;
              Reporter.ReportError(E);
              if I > 0 then
                Target.Stop(True);
            end;
          end;
        end;
      end;
    except
      on E: Exception do
        if IsOpen then
        begin
          Buffer.SetException(E);
          ReportError(E);
        end;
    end;
  finally
    Stop(True);
  end;
end;

procedure TGXNet.JoinWorker;
var
  Worker: TThread;
begin
  FGuard.Acquire;
  try
    Worker := FWorker;
    if (Worker = nil) or (Worker.ThreadID = TThread.CurrentThread.ThreadID) then
      Exit;
    FWorker := nil;
  finally
    FGuard.Release;
  end;
  Worker.WaitFor;
  Worker.Free;
end;

procedure TGXNet.Open;
var
  Config: TGXSocketOptions;
  Sock: IGXSocket;
begin
  if FChild then
    raise EInvalidOp.Create(Msg(nmAttached));
  if FClosing or FOpening or (Assigned(FWorker) and
    (FWorker.ThreadID = TThread.CurrentThread.ThreadID)) then
    raise EInvalidOp.Create(Msg(nmReopen));
  FOpening := True;
  try
    Close;
    Validate;
    State(msOpening);
    Config.Tcp := FProtocol = ntTCP;
    Config.Server := FServer;
    Config.IPv6 := FIPv6 or (Pos(':', FHost) > 0);
    Config.WaitTime := FWaitTime;
    Config.Backlog := FBacklog;
    Config.KeepAlive := FKeepAlive;
    Config.Idle := FIdle;
    Config.Interval := FInterval;
    Config.Retries := FRetries;
    Config.Language := FLanguage;
    try
      Sock := OpenSocket(FHost, FPort, Config);
      StartSession(not Config.Tcp);
      FPackets.Reset;
      FGuard.Acquire;
      try
        FSocket := Sock;
      finally
        FGuard.Release;
      end;
      State(msOpen);
      FGuard.Acquire;
      try
        if FSocket = Sock then
        begin
          FWorker := TNetWorker.Create(Self);
          FWorker.Start;
        end;
      finally
        FGuard.Release;
      end;
    except
      if IsOpen then
        Close
      else
      begin
        EndSession;
        State(msClosed);
      end;
      raise;
    end;
  finally
    FOpening := False;
  end;
end;

procedure TGXNet.Stop(Finished: Boolean);
var
  Sock: IGXSocket;
  Parent: TGXNet;
  Peers: array of IGXNet;
  I: Integer;
begin
  FGuard.Acquire;
  try
    if FSocket = nil then
      Exit;
    FClosing := True;
    Sock := FSocket;
    FSocket := nil;
    Parent := FParent;
    FParent := nil;
    SetLength(Peers, FClients.Count);
    for I := 0 to FClients.Count - 1 do
      Peers[I] := FClients[I];
  finally
    FGuard.Release;
  end;
  try
    if Finished then
      Buffer.Finish
    else
      EndSession;
    State(msClosing);
    Sock.Shutdown;
    for I := 0 to High(Peers) do
      Peers[I].Close;
    if Parent <> nil then
      Parent.RemovePeer(Self, Sock.Handle);
    State(msClosed);
  finally
    FClosing := False;
  end;
end;

procedure TGXNet.Close;
begin
  Stop(False);
  JoinWorker;
end;

end.
