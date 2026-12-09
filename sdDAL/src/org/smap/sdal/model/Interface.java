package org.smap.sdal.model;

import java.util.HashMap;

/*
 * A named connection to another system, owned by an organisation
 *
 * config holds settings that may be shown.  secrets holds passwords, tokens and keys: on the way
 * out to a browser each one is replaced by Secrets.PLACEHOLDER, and a placeholder coming back
 * means keep the stored value.
 */
public class Interface {

	public static final String TYPE_SHAREPOINT = "sharepoint";
	public static final String TYPE_DHIS2 = "dhis2";
	public static final String TYPE_WFP = "wfp_gateway";

	public int id;
	public int o_id;
	public String name;
	public String type;
	public boolean enabled = true;
	public HashMap<String, String> config = new HashMap<>();
	public HashMap<String, String> secrets = new HashMap<>();
	public String last_tested;
	public String last_test_result;
	public boolean in_use;			// Read only.  Something refers to the name, so it cannot change

	public String getConfig(String key) {
		return config == null ? null : config.get(key);
	}

	public String getSecret(String key) {
		return secrets == null ? null : secrets.get(key);
	}
}
