package org.smap.sdal.model;

/*
 * One property of a question that differs between the surveys of a bundle
 * field is the codebook property, such as label, type or relevance; value is null when it is not set
 */
public class CodebookDifference {
	public String field;
	public String value;

	public CodebookDifference(String field, String value) {
		this.field = field;
		this.value = value;
	}
}
