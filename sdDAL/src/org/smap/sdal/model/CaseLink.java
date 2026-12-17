package org.smap.sdal.model;

/*
 * A link from one case to another, as seen from one of them
 */
public class CaseLink {
	public int id;
	public String relation;			// related || duplicate_of || has_duplicate || parent_of || child_of
	public String note;
	public String createdBy;
	public String createdAt;
	public int sId;					// The other record's survey, to open it
	public String surveyName;
	public String instanceid;		// The other record's current version
	public int prikey;
	public String key;				// The other record's key, if its survey has one
	public boolean closed;
	public boolean deleted;
	public String assigned;
}
