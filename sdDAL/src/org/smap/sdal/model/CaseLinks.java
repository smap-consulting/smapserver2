package org.smap.sdal.model;

import java.util.ArrayList;

/*
 * The links of a case, and the number linked to records the user cannot see
 */
public class CaseLinks {
	public ArrayList<CaseLink> links = new ArrayList<>();
	public int hidden;
}
