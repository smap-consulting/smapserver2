package org.smap.sdal.model;

import java.util.ArrayList;
import java.util.List;

/*
 * Where a bundle's forms hold a person: the form, main or a repeating group, and the questions, by column name,
 * holding what identifies them.  Each is optional but there must be a name, phone, id or email.  The role is
 * its name or, for a repeat that lists everybody involved, the answer to roleQuestion.
 */
public class PersonRole {
	public String name;					// e.g. Complainant
	public String roleQuestion;			// The answer naming the role, used when there is no name
	public String form;					// The form name, main for the main form
	public List<String> nameQuestions = new ArrayList<>();	// One or more, e.g. first name and surname
	public String dobQuestion;
	public String phoneQuestion;
	public String idQuestion;
	public String emailQuestion;

	/*
	 * Identifies the role definition, so a mention keeps its identity while the role's questions change
	 */
	public String key() {
		return (form == null ? "main" : form) + ":" + (name != null && !name.trim().isEmpty() ? name.trim()
				: "?" + (roleQuestion == null ? "" : roleQuestion));
	}

	public List<String> columns() {
		List<String> cols = new ArrayList<>();
		if(nameQuestions != null) {
			for(String n : nameQuestions) {
				if(n != null && !n.trim().isEmpty()) {
					cols.add(n.trim());
				}
			}
		}
		for(String c : new String[] {dobQuestion, phoneQuestion, idQuestion, emailQuestion}) {
			if(c != null && !c.trim().isEmpty()) {
				cols.add(c.trim());
			}
		}
		return cols;
	}
}
