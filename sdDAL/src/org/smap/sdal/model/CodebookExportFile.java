package org.smap.sdal.model;

import java.util.ArrayList;

/*
 * A data file, as written by the csv export of one form, for the standard codebook exports
 */
public class CodebookExportFile {
	public String formName;
	public String fileName;			// The name of the file as exported
	public String parentForm;		// Null for the main form
	public String repeatLabel;
	public ArrayList<CodebookExportVariable> variables = new ArrayList<> ();
}
