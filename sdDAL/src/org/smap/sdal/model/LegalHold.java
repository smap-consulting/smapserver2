package org.smap.sdal.model;

/*
 * A legal hold on a bundle, or on one case of it
 */
public class LegalHold {
	public int id;
	public String groupSurveyIdent;
	public String bundleName;
	public String tableName;		// Set for a case
	public String thread;			// Set for a case
	public String reason;
	public String placedBy;
	public String placedAt;
	public String releasedBy;
	public String releasedAt;
	public String releaseReason;
}
