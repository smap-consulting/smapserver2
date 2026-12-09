package org.smap.sdal.model;

import java.util.HashMap;

/*
 * One field of a notification that sends records to an interface
 */
public class InterfaceFieldMap {
	public static final String OUT = "out";
	public static final String IN = "in";
	public static final String BOTH = "both";

	public String question;				// Smap question name
	public String external;				// SharePoint column, or WFP field path e.g. case_data.description
	public String direction;			// out (default), in or both
	public String type;					// How the value is sent: "" (text), number or boolean
	public HashMap<String, String> values;	// Smap value to external value

	public boolean sends() {
		return direction == null || direction.isEmpty() || OUT.equals(direction) || BOTH.equals(direction);
	}

	public boolean receives() {
		return IN.equals(direction) || BOTH.equals(direction);
	}
}
