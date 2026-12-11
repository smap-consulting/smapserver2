package org.smap.sdal.model;

/*
 * A form of one survey that is part of a form in a bundle codebook
 */
public class CodebookFormSource {
	public int sId;
	public String sIdent;
	public int formId;
	public int parentFormId;

	public CodebookFormSource(int sId, String sIdent, int formId, int parentFormId) {
		this.sId = sId;
		this.sIdent = sIdent;
		this.formId = formId;
		this.parentFormId = parentFormId;
	}
}
