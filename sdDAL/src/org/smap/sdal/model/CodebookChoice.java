package org.smap.sdal.model;

import java.util.ArrayList;

public class CodebookChoice {
	public String value;
	public String label;
	public ArrayList<String> surveys;			// Bundle codebook: surveys that offer it, when not all that have the question do
	public ArrayList<String> otherLabels;		// Bundle codebook: other labels, each followed by the surveys that use it
	public transient String columnName;		// Used in the column name of a select multiple that is not compressed

	public CodebookChoice(String value, String label) {
		this.value = value;
		this.label = label;
	}
}
