package org.smap.sdal.model;

import java.util.ArrayList;

/*
 * A column of exported data, described for the standard codebook exports (DDI, Frictionless)
 * Named as the column is named in the export
 */
public class CodebookExportVariable {
	public String name;				// Column name in the export
	public String questionName;		// Question the column holds data for, null for system columns
	public String label;
	public String questionText;
	public String hint;
	public String type;				// XLSForm style type of the question, or the system column type
	public String dataType;			// string, integer, number, date, datetime, time, boolean
	public String format;			// What the value holds, in words
	public String universe;			// Relevance
	public String derivation;		// Calculation
	public String pii;
	public boolean required;		// Always required, there is no relevance that can hide it
	public String notes;
	public ArrayList<CodebookChoice> categories;	// Values with labels
	public transient String choiceValue;	// The choice a select multiple column is for
	public boolean closedCategories;	// True if only the listed values can occur
}
