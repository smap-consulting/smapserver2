package org.smap.sdal.model;

public class CodebookChoice {
	public String value;
	public String label;
	public transient String columnName;		// Used in the column name of a select multiple that is not compressed

	public CodebookChoice(String value, String label) {
		this.value = value;
		this.label = label;
	}
}
