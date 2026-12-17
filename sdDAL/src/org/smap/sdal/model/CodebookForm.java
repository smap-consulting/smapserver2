package org.smap.sdal.model;

import java.util.ArrayList;

/*
 * A form in a codebook.  The main form or a repeat.
 */
public class CodebookForm {
	public String name;
	public transient int formId;		// Not sent to the page
	public transient int parentFormId;
	public transient String tableName;
	public String parentForm;		// Name of the parent form, null for the main form
	public String repeatName;		// Name of the repeat question in the parent form
	public String repeatLabel;
	public String repeatCount;		// Fixed count or expression
	public String repeatRelevance;
	public ArrayList<CodebookVariable> variables = new ArrayList<> ();
	public ArrayList<String> surveys;			// Bundle codebook: surveys that have this form
	public transient ArrayList<CodebookFormSource> sources;	// Bundle codebook: the form in each survey
}
