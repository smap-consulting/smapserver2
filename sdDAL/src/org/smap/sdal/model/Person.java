package org.smap.sdal.model;

import java.util.ArrayList;

/*
 * A person: the mentions that are the same person, those in cases the user can see.  Not the contacts of the
 * campaign module, which are the people table.
 */
public class Person {
	public int id;
	public String name;
	public ArrayList<PersonMention> mentions = new ArrayList<>();
	public ArrayList<PersonSuggestion> suggestions = new ArrayList<>();
	public int hidden;				// Mentions in cases the user cannot see
	public String contactStatus;	// When the person's email is a contact: new, pending, subscribed, unsubscribed
	public String contactLabel;		// contactStatus in the user's language
}
