package org.smap.sdal.model;

import java.util.ArrayList;

/*
 * Frequencies for a codebook: how the collected data is spread across each question
 * Only the records the user can see are counted.
 * A count from 1 to SMALL - 1 is replaced by FEW when small counts are hidden, so that a
 * person cannot be picked out from a codebook that is passed around.  A count that would let a
 * FEW count be worked out is replaced by HIDDEN
 */
public class CodebookFrequencies {

	public static final int SMALL = 5;		// Counts below this, other than 0, are hidden
	public static final long FEW = -1;		// A count from 1 to SMALL - 1 that has been hidden
	public static final long HIDDEN = -2;	// A larger count hidden because it would give a FEW count away

	public int surveyId;
	public long records;					// Records in the main form
	public String latest;					// Time of the latest upload
	public boolean smallHidden;				// Counts from 1 to SMALL - 1 are hidden
	public int small = SMALL;
	public String counted;					// When the counts were made, they are reused for a few minutes
	public boolean medianLeftOut;			// Too many records to sort for the median
	public ArrayList<Form> forms = new ArrayList<> ();

	public static class Form {
		public String name;
		public long rows;					// Records, or repeat rows for a repeat
		public ArrayList<Variable> variables = new ArrayList<> ();
	}

	public static class Variable {
		public String name;					// Question name, as in the codebook
		public boolean restricted;			// The user's role cannot see the question
		public Long answered;
		public Long missing;				// Not answered, or not asked
		public ArrayList<Choice> choices;	// Select questions
		public Long other;					// Answers to a select one that are not one of the choices
		public Double min;					// Numbers
		public Double max;
		public Double mean;
		public Double median;
		public Double sd;
		public String first;				// Dates and times
		public String last;
	}

	public static class Choice {
		public String value;
		public long count;
		public Double percent;				// Of the answered, null when the count is hidden
	}
}
