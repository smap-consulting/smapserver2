package org.smap.sdal.model;

/*
 * The retention of a bundle: its setting, the cases due to be disposed of, and the last disposal
 */
public class RetentionStatus {
	public int months;					// 0 keeps cases for ever
	public String action;				// delete || anonymise
	public boolean caseStatus;			// Kept from when a case closes, otherwise from the last submission
	public int dueNow;					// Cases that would be disposed of now
	public int dueSoon;					// Cases that would be by 30 days from now, including those due now
	public boolean bundleHeld;			// Nothing is disposed of while the bundle is under legal hold
	public int heldCases;				// Cases kept as they are under legal hold
	public int piiQuestions;			// Questions flagged as personal data, all that anonymise clears
	public String lastDisposedAt;
	public String lastAction;
	public int lastCases;
	public int disposedTotal;
}
