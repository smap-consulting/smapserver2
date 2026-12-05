package org.smap.sdal.model;

import java.util.ArrayList;
import java.util.HashMap;

/*
 * What is kept of a case whose data was erased
 * No answers and no key, as keys are often names or identity numbers.  Owners are user ids.
 */
public class AuditCaseSummary {
	public String tableName;
	public String thread;
	public String created;
	public String closed;
	public String closingStatus;
	public ArrayList<Integer> owners = new ArrayList<>();
	public HashMap<String, Integer> eventCounts = new HashMap<>();
}
