package org.smap.sdal.model;

/*
 * A person mentioned in a case, as shown to a user who can see the case
 */
public class PersonMention {
	public int id;
	public int personId;
	public String role;
	public String name;
	public String dob;
	public String phone;
	public String idNumber;
	public String email;
	public int sId;
	public String surveyName;
	public String instanceid;
	public int prikey;
	public String key;
	public boolean closed;
	public boolean deleted;
	public int otherCases;		// Other cases the person is in, that the user can see
}
