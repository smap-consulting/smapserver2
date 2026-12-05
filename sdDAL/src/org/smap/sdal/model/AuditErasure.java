package org.smap.sdal.model;

import java.util.ArrayList;

/*
 * The record of an erasure of survey data
 * It says what was erased, how, when and by whom, and holds no record data
 */
public class AuditErasure {
	public int id;
	public int oId;
	public int pId;
	public int sId;
	public String surveyIdent;
	public String surveyName;
	public String groupSurveyIdent;
	public String how;
	public String reason;
	public String erasedBy;
	public String erasedAt;
	public ArrayList<String> tables = new ArrayList<>();
	public int records;
	public int cases;
	public int events;
}
