package org.smap.sdal.model;

/*
 * Two people who may be the same, from a mention of each
 */
public class PersonSuggestion {
	public int id;					// The match
	public float score;
	public int personA;
	public String nameA;
	public int personB;
	public String nameB;
	public String created;
	public java.util.List<PersonMention> mentionsB;	// The cases the user can see the other person in
}
