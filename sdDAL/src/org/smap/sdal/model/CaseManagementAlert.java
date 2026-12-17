package org.smap.sdal.model;

public class CaseManagementAlert {
	public static final String SINCE_START = "start";			// Timed from when the case was created or reopened
	public static final String SINCE_ACTIVITY = "activity";	// Timed from the last change, assignment or message on the case

	public int id;
	public String group_survey_ident;
	public String name;
	public String period;
	public String filter;
	public String since;			// start (default) or activity
	public boolean unassigned;		// Only cases that nobody is assigned to

	public CaseManagementAlert(int id, String group_survey_ident, String name, String period, String filter,
			String since, boolean unassigned) {
		this.id = id;
		this.group_survey_ident = group_survey_ident;
		this.name = name;
		this.period = period;
		this.filter = filter;
		this.since = since;
		this.unassigned = unassigned;
	}

	public boolean fromActivity() {
		return SINCE_ACTIVITY.equals(since);
	}
}
