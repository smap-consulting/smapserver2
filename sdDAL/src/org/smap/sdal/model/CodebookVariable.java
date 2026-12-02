package org.smap.sdal.model;

import java.util.ArrayList;

/*
 * A question that holds data
 */
public class CodebookVariable {
	public int number;				// Position in the codebook
	public String name;				// The question name
	public String group;			// Labels of the groups that contain the question, outermost first, separated by " / "
	public String label;
	public String hint;
	public String type;				// Type as written in an XLSForm, without the list name
	public String listName;
	public String required;			// "yes" or the expression
	public String relevance;
	public String constraint;
	public String constraintMessage;
	public String calculation;
	public String defaultValue;
	public String readOnly;			// "yes" or the expression
	public String choiceFilter;
	public String appearance;
	public String parameters;
	public String pii;				// null, pii or anonymise
	public String choicesSource;	// Where choices come from when they are not listed
	public ArrayList<CodebookChoice> choices;
}
