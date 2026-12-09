package org.smap.sdal.managers;

/*****************************************************************************

This file is part of SMAP.

SMAP is free software: you can redistribute it and/or modify
it under the terms of the GNU General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

SMAP is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU General Public License for more details.

You should have received a copy of the GNU General Public License
along with SMAP.  If not, see <http://www.gnu.org/licenses/>.

 ******************************************************************************/

import java.sql.Connection;
import java.sql.SQLException;

import org.smap.sdal.model.Dhis2Server;
import org.smap.sdal.model.Interface;

/*
 * The DHIS2 connection belonging to an organisation, read from its dhis2 interface
 *
 * The connection is created, changed and tested through InterfaceManager.  This gives the DHIS2
 * code the shape it already uses.
 *
 * The token is write only.  It is never returned by get(), because anything the API returns can
 * end up in a browser, a log or a support ticket.  Callers that need to make a request use
 * getWithToken()
 */
public class Dhis2ServerManager {

	/*
	 * The organisation's connection, without its token.  Null if none has been set up
	 */
	public Dhis2Server get(Connection sd, int oId) throws SQLException {
		Interface i = new InterfaceManager().getByType(sd, oId, Interface.TYPE_DHIS2);
		return i == null ? null : fromInterface(i, false);
	}

	/*
	 * The connection including its token, for making a request
	 * Never hand the result of this to anything that serialises to a client
	 */
	public Dhis2Server getWithToken(Connection sd, int oId) throws SQLException {
		Interface i = new InterfaceManager().getByType(sd, oId, Interface.TYPE_DHIS2);
		return i == null ? null : fromInterface(i, true);
	}

	public static Dhis2Server fromInterface(Interface i, boolean withToken) {
		Dhis2Server s = new Dhis2Server();
		s.id = i.id;
		s.o_id = i.o_id;
		s.label = i.name;
		s.base_url = i.getConfig("base_url");
		s.api_version = i.getConfig("api_version");
		s.last_tested = i.last_tested;
		s.last_test_result = i.last_test_result;
		s.enabled = i.enabled;
		String token = i.getSecret("api_token");
		s.token_set = token != null && !token.isEmpty();
		if(withToken) {
			s.api_token = token;
		}
		return s;
	}
}
