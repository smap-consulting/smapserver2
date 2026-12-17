package org.smap.sdal.model;

/*
 * A person found by a search, with how many cases the user can see them in
 */
public class PersonSearchResult {
	public int id;
	public String name;
	public String roles;
	public int cases;
	public boolean suggested;		// There is an open suggestion that they are somebody else
}
