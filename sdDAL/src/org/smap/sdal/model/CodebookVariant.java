package org.smap.sdal.model;

import java.util.ArrayList;

/*
 * In a bundle codebook, how a question differs in some of the surveys from how most of them have it
 */
public class CodebookVariant {
	public ArrayList<String> surveys = new ArrayList<> ();
	public ArrayList<CodebookDifference> differences = new ArrayList<> ();
}
