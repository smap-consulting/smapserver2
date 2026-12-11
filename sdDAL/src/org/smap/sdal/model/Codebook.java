package org.smap.sdal.model;

import java.util.ArrayList;

/*
 * A codebook, built from a survey definition, that documents each question that holds data
 */
public class Codebook {
	public int surveyId;
	public String surveyName;
	public String surveyIdent;
	public int version;
	public String project;
	public String basedOn;
	public String language;							// The language the labels are in
	public boolean rtl;
	public ArrayList<String> languages = new ArrayList<> ();	// All languages in the survey
	public String generated;							// Time the codebook was created
	public String generatedBy;
	public transient String generatedIso;		// Time the codebook was created as ISO 8601, for the standard exports
	public int variableCount;
	public ArrayList<CodebookVariable> meta = new ArrayList<> ();	// Preloads such as start time and device
	public ArrayList<CodebookForm> forms = new ArrayList<> ();

	/*
	 * Bundles.  inBundle is set when other surveys the user can see share the survey's records.  A bundle codebook
	 * describes the questions of all of them, each with the surveys that include it
	 */
	public boolean inBundle;
	public boolean bundle;
	public String bundleName;
	public ArrayList<String> bundleSurveys;		// Surveys included, the one opened first
	public int bundleOmitted;					// Surveys in the bundle the user cannot see
}
