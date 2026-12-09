package org.smap.sdal.model;

import java.util.ArrayList;
import java.util.HashMap;

/*
 * Reference data read from an interface and cached as an organisation level CSV
 * A form refers to it as "{interface name}_{smap_name}"
 */
public class InterfaceResource {

	public int id;
	public int o_id;
	public int interface_id;
	public String smap_name;
	public String resource;			// SharePoint list title, DHIS2 resource type, WFP endpoint
	public HashMap<String, String> params = new HashMap<>();
	public int refresh_minutes;
	public boolean enabled = true;

	// Read only
	public String interface_name;
	public String interface_type;
	public String file_name;
	public String last_sync;
	public String last_sync_result;
	public int row_count;
	public int csv_table_id;
	public ArrayList<CsvHeader> headers;	// Null until the first sync

	public String getParam(String key) {
		return params == null ? null : params.get(key);
	}
}
