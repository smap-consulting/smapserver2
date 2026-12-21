package org.smap.sdal.model;

import java.util.ArrayList;

/*
This file is part of SMAP.

SMAP is free software: you can redistribute it and/or modify
it under the terms of the GNU General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

SMAP is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU General Public License for more details.

You should have received a copy of the GNU General Public License
along with SMAP.  If not, see <http://www.gnu.org/licenses/>.

*/

public class User {
	public int id;
	public String ident;
	public String name;
	public String settings;		// JSON for customer configurable settings
	public String signature;
	public String language;
	public String email;
	public String password;
	public boolean allow_email;
	public boolean allow_facebook;
	public boolean allow_twitter;
	public boolean can_edit;
	public boolean enable_redact;
	public boolean email_task;
	public String ft_send_location;
	public int current_project_id;
	public int current_survey_id;	// deprecate
	public String current_survey_ident;
	public int current_task_group_id;
	public int o_id;
	public int e_id;
	public String current_org_name;
	public int current_org_id;
	public String organisation_name;
	public String company_name;
	public String company_address;
	public String company_phone;
	public String company_email;
	public ArrayList<UserGroup> groups;
	public ArrayList<Project> projects;
	public ArrayList<Role> roles;
	public ArrayList<Organisation> orgs;
	public ArrayList<GroupSurvey> groupSurveys;
	public boolean imported;
	public boolean keepProjects;
	public boolean sendEmail;
	public boolean delSig;
	public Action action_details;
	public String lastalert;
	public boolean seen;
	public int totalTasks;
	public boolean billing_enabled;
	public boolean singleSubmission;
	public boolean all;		// Set on delete when the user should be deleted from all organisations
	public String timezone;
	public String enterprise_name;
	public boolean set_as_theme;
	public String navbar_color;
	public String navbar_text_color;
	public String training;
	public int refresh_rate;
	public String ft_input_method;
	public int ft_im_ri;
	public int ft_im_acc;
	public boolean passwordExpired;
	public boolean twoFactorEnabled;	// Read only - two factor is changed through its own service, never by saving a user
	public boolean twoFactorRequired;	// Set on the logged in user when a code is needed before the console can be used
	public boolean twoFactorEnrolRequired;	// Two factor must be set up, required by the server or organisation
	public String twoFactorDue;			// When it must be set up by, UTC ISO 8601, null if not required
	public String hidden_modules;		// Modules hidden from the user's Modules menu, comma separated (see SmapModules)
	public String start_module;			// The module the user starts in after logging on, null for the default
	public String landing_module;		// Read only - the module the user starts in, worked out from the above and their groups
	public String landing_page;			// Read only - the page of that module

	public boolean hasSecurityGroup(int id) {
		for(UserGroup ug : groups) {
			if(ug.id == id) {
				return true;
			}
		}
		return false;
	}
	
}
