package org.smap.sdal.model;

/*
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

*/

import java.util.ArrayList;

/*
 * An external module, as described by the module.json it is deployed with
 */
public class ExternalModule {
	public String id;					// Lower case letters, digits and underscore; the module is served at /module/<id>/
	public String name;
	public String version;
	public String home;					// Page the Modules menu opens, relative to /module/<id>/
	public ArrayList<String> groups;	// Security groups that can open the module.  Server Owner is always included
	public int[] groupIds;				// The same groups as ids, set when listed for the client
	public ArrayList<Integer> orgs;		// Organisations that can use the module, as ids.  Null or empty for all
	public boolean running;
	public String url;					// Set when the module is listed for a user
}
