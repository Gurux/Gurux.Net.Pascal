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

/// Localized diagnostics for network endpoints.
unit Gurux.Net.Messages;

interface

type
  /// Message identifiers independent of the selected language.
  TGXNetMessage = (
    /// Invalid port.
    nmPort,
    /// Invalid host name.
    nmHost,
    /// Server
    nmServer,
    /// A destination address is required.
    nmDestination,
    /// An attached client cannot reconnect.
    nmAttached,
    /// Attach a TCP client before receiving.
    nmAttach,
    /// Client is not connected.
    nmPeer,
    /// Close the media before changing settings.
    nmClosed,
    /// The network operation timed out.
    nmTimeout,
    /// Invalid TCP keepalive settings.
    nmKeepAlive,
    /// Invalid connection.
    nmConnection,
    /// Invalid network limits.
    nmLimits,
    /// Invalid network protocol.
    nmProtocol,
    /// %s failed with socket error %d.
    nmSocket,
    /// Cannot reopen from a worker callback.
    nmReopen
  );

/// Select Finnish or English for a language tag. Empty uses the process environment.
function NetMessage(Id: TGXNetMessage; const Language: string = ''): string;

implementation

uses SysUtils;

resourcestring
  SPort = 'Invalid port.';
  SPortFi = 'Virheellinen portti.';
  SHost = 'Invalid host name.';
  SHostFi = 'Virheellinen is'#228'nt'#228'nimi.';
  SServer = 'Server';
  SServerFi = 'Palvelin';
  SDestination = 'A destination address is required.';
  SDestinationFi = 'Kohdeosoite on pakollinen.';
  SAttached = 'An attached client cannot reconnect.';
  SAttachedFi = 'Liitetty asiakas ei voi muodostaa yhteytt'#228' uudelleen.';
  SAttach = 'Attach a TCP client before receiving.';
  SAttachFi = 'Liit'#228' TCP-asiakas ennen vastaanottoa.';
  SPeer = 'Client is not connected.';
  SPeerFi = 'Asiakas ei ole yhteydess'#228'.';
  SClosed = 'Close the media before changing settings.';
  SClosedFi = 'Sulje yhteys ennen asetusten muuttamista.';
  STimeout = 'The network operation timed out.';
  STimeoutFi = 'Verkkotoiminnon aikakatkaisu.';
  SKeepAlive = 'Invalid TCP keepalive settings.';
  SKeepAliveFi = 'Virheelliset TCP-yhteyden yll'#228'pitoasetukset.';
  SConnection = 'Invalid connection.';
  SConnectionFi = 'Virheellinen yhteys.';
  SLimits = 'Invalid network limits.';
  SLimitsFi = 'Virheelliset verkkoyhteyden raja-arvot.';
  SProtocol = 'Invalid network protocol.';
  SProtocolFi = 'Virheellinen verkkoprotokolla.';
  SSocket = '%s failed with socket error %d.';
  SSocketFi = '%s ep'#228'onnistui. Verkkovirhe %d.';
  SReopen = 'Cannot reopen from a worker callback.';
  SReopenFi = 'Yhteytt'#228' ei voi avata uudelleen tapahtumak'#228'sittelij'#228'ss'#228'.';

function NetMessage(Id: TGXNetMessage; const Language: string): string;
var
  Locale: string;
begin
  Locale := Language;
  if Locale = '' then
    Locale := GetEnvironmentVariable('LANGUAGE');
  if Locale = '' then
    Locale := GetEnvironmentVariable('LC_ALL');
  if Locale = '' then
    Locale := GetEnvironmentVariable('LC_MESSAGES');
  if Locale = '' then
    Locale := GetEnvironmentVariable('LANG');
  Locale := LowerCase(Locale);
  if (Locale = 'fi') or (Pos('fi_', Locale) = 1) or (Pos('fi-', Locale) = 1) or
    (Pos('fi.', Locale) = 1) or (Pos('fi:', Locale) = 1) then
    case Id of
      nmPort: Exit(SPortFi);
      nmHost: Exit(SHostFi);
      nmServer: Exit(SServerFi);
      nmDestination: Exit(SDestinationFi);
      nmAttached: Exit(SAttachedFi);
      nmAttach: Exit(SAttachFi);
      nmPeer: Exit(SPeerFi);
      nmClosed: Exit(SClosedFi);
      nmTimeout: Exit(STimeoutFi);
      nmKeepAlive: Exit(SKeepAliveFi);
      nmConnection: Exit(SConnectionFi);
      nmLimits: Exit(SLimitsFi);
      nmProtocol: Exit(SProtocolFi);
      nmSocket: Exit(SSocketFi);
      nmReopen: Exit(SReopenFi);
    end;
  case Id of
    nmPort: Result := SPort;
    nmHost: Result := SHost;
    nmServer: Result := SServer;
    nmDestination: Result := SDestination;
    nmAttached: Result := SAttached;
    nmAttach: Result := SAttach;
    nmPeer: Result := SPeer;
    nmClosed: Result := SClosed;
    nmTimeout: Result := STimeout;
    nmKeepAlive: Result := SKeepAlive;
    nmConnection: Result := SConnection;
    nmLimits: Result := SLimits;
    nmProtocol: Result := SProtocol;
    nmSocket: Result := SSocket;
    nmReopen: Result := SReopen;
  else
    Result := '';
  end;
end;

end.
