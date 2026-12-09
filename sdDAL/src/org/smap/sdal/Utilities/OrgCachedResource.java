package org.smap.sdal.Utilities;

import java.sql.Connection;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.smap.sdal.managers.InterfaceManager;
import org.smap.sdal.model.Interface;

/*
 * Reference data cached at organisation level and served to forms as a CSV
 *
 * These resources share a shape: rows live in a table in the csv schema, they belong to the
 * organisation rather than to a survey (so sId is 0), the name carries no .csv suffix, and the
 * file is served from the organisation media directory.  The only thing that differs between
 * them is where the rows came from.
 *
 * A resource is named "{interface name}_{resource name}".  Interface names cannot contain "_",
 * so the text before the first "_" says which interface, if any, a file name belongs to.  The
 * manifest type is the interface type.
 *
 * Interface names are read from the database and held for a short time, they change rarely.
 */
public class OrgCachedResource {

	private static Logger log = Logger.getLogger(OrgCachedResource.class.getName());

	private static final long TTL_MS = 60_000;

	// Manifest types.  These reach FieldTask, which treats them all as a CSV
	private static final Set<String> TYPES = new HashSet<>(Arrays.asList(
			Interface.TYPE_SHAREPOINT, Interface.TYPE_DHIS2, Interface.TYPE_WFP));

	private static volatile Map<Integer, HashMap<String, String>> names = null;
	private static volatile long loaded = 0;

	/*
	 * Forget the names, after an interface is added, renamed or deleted
	 */
	public static void invalidate() {
		names = null;
	}

	/*
	 * True if this file name refers to an organisation level cached resource
	 */
	public static boolean isCached(Connection sd, int oId, String fileName) {
		return getType(sd, oId, fileName) != null;
	}

	/*
	 * True if this manifest type is an organisation level cached resource
	 */
	public static boolean isCachedType(String type) {
		return type != null && TYPES.contains(type);
	}

	/*
	 * The manifest type for a file name, or null if it is not a cached resource
	 */
	public static String getType(Connection sd, int oId, String fileName) {
		if(fileName == null) {
			return null;
		}
		int idx = fileName.indexOf('_');
		if(idx <= 0) {
			return null;
		}
		HashMap<String, String> org = getNames(sd).get(oId);
		return org == null ? null : org.get(fileName.substring(0, idx));
	}

	/*
	 * The name without a .csv suffix, which is how these are stored and how pulldata() refers to them
	 */
	public static String baseName(String fileName) {
		if(fileName == null) {
			return null;
		}
		return fileName.endsWith(".csv")
				? fileName.substring(0, fileName.length() - 4)
				: fileName;
	}

	private static Map<Integer, HashMap<String, String>> getNames(Connection sd) {
		Map<Integer, HashMap<String, String>> n = names;
		if(n == null || System.currentTimeMillis() - loaded > TTL_MS) {
			try {
				n = new InterfaceManager().getAllNames(sd);
				names = n;
				loaded = System.currentTimeMillis();
			} catch (Exception e) {
				log.log(Level.SEVERE, "Reading interface names", e);
				if(n == null) {
					n = new HashMap<>();
				}
			}
		}
		return n;
	}
}
