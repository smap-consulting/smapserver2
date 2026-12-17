package org.smap.sdal.model;

import java.util.ArrayList;

/*
 * Whether a survey's bundle, or any of its cases, is held.  No reasons, for pages that only show that it is.
 */
public class LegalHoldStatus {
	public boolean bundle;
	public ArrayList<String> threads = new ArrayList<>();
}
