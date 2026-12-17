package org.smap.sdal.constants;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ResourceBundle;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.model.ExternalModule;
import org.smap.sdal.model.User;
import org.smap.sdal.model.UserGroup;

/*
 * The modules in the client's Modules menu, and the security groups that give access to each.
 * An administrator can hide modules from a user and choose the module a user starts in after logging on.
 * Hiding a module only changes the menu; the services behind it are protected by the security groups as before.
 * The same list is in the client (common.js), keep them in step.
 *
 * External modules (see ModuleManager) are modules too: they can be hidden and chosen as the start module.  They are
 * named by their id, which cannot be the name of a core module, and the groups that give access to each are set by the
 * server owner.  Methods that take a list of external modules include them; the others cover only the core modules.
 */
public class SmapModules {

	public static final String EDIT = "edit";
	public static final String ADMIN = "admin";
	public static final String WEBFORMS = "webforms";
	public static final String CONSOLE = "console";
	public static final String ANALYSIS = "analysis";
	public static final String WORKFLOW = "workflow";
	public static final String MAILOUTS = "mailouts";
	public static final String API = "api";
	public static final String REPORTS = "reports";
	public static final String LOCATIONS = "locations";
	public static final String OPERATIONS = "operations";
	public static final String BILLING = "billing";
	public static final String PRIVACY = "privacy";
	public static final String INGEST = "ingest";

	/*
	 * Module, in menu order, to the groups that give access to it.  An empty list means any user
	 */
	private static final Map<String, int[]> MODULES = new LinkedHashMap<>();
	static {
		MODULES.put(EDIT, new int[] {Authorise.ADMIN_ID, Authorise.ANALYST_ID});
		MODULES.put(ADMIN, new int[] {Authorise.ADMIN_ID, Authorise.ANALYST_ID});
		MODULES.put(WEBFORMS, new int[] {});
		MODULES.put(CONSOLE, new int[] {Authorise.ADMIN_ID, Authorise.ANALYST_ID, Authorise.MANAGE_ID});
		MODULES.put(ANALYSIS, new int[] {Authorise.ANALYST_ID, Authorise.VIEW_DATA_ID});
		MODULES.put(WORKFLOW, new int[] {Authorise.ADMIN_ID, Authorise.ANALYST_ID, Authorise.MANAGE_ID, Authorise.MANAGE_TASKS_ID});
		MODULES.put(MAILOUTS, new int[] {Authorise.ADMIN_ID, Authorise.ANALYST_ID});
		MODULES.put(API, new int[] {Authorise.ADMIN_ID, Authorise.ANALYST_ID});
		MODULES.put(REPORTS, new int[] {Authorise.ADMIN_ID, Authorise.ANALYST_ID, Authorise.MANAGE_ID, Authorise.MANAGE_TASKS_ID});
		MODULES.put(LOCATIONS, new int[] {Authorise.ADMIN_ID, Authorise.ANALYST_ID});
		MODULES.put(OPERATIONS, new int[] {Authorise.ADMIN_ID});
		MODULES.put(BILLING, new int[] {Authorise.ORG_ID, Authorise.ENTERPRISE_ID, Authorise.ADMIN_ID});
		MODULES.put(PRIVACY, new int[] {Authorise.DPO_ID});
		MODULES.put(INGEST, new int[] {Authorise.ADMIN_ID, Authorise.TEMPLATE_SUBMIT_ID});
	}

	/*
	 * The page each module opens on
	 */
	private static final Map<String, String> PAGES = new LinkedHashMap<>();
	static {
		PAGES.put(EDIT, "/edit.html");
		PAGES.put(ADMIN, "/app/fieldManager/surveyManagement.html");
		PAGES.put(WEBFORMS, "/app/myWork/index.html");
		PAGES.put(CONSOLE, "/app/tasks/managed_forms.html");
		PAGES.put(ANALYSIS, "/app/fieldAnalysis/index.html");
		PAGES.put(WORKFLOW, "/app/tasks/workflow.html");
		PAGES.put(MAILOUTS, "/app/tasks/campaign.html");
		PAGES.put(API, "/app/api.html");
		PAGES.put(REPORTS, "/app/reports.html");
		PAGES.put(LOCATIONS, "/app/userTrail.html");
		PAGES.put(OPERATIONS, "/app/operations.html");
		PAGES.put(BILLING, "/app/fieldManager/billing.html");
		PAGES.put(PRIVACY, "/app/fieldManager/privacy.html");
		PAGES.put(INGEST, "/app/ingest.html");
	}

	public static String page(String module) {
		return page(module, null);
	}

	public static String page(String module, List<ExternalModule> external) {
		if(module == null) {
			return null;
		}
		String page = PAGES.get(module);
		if(page == null) {
			ExternalModule m = find(module, external);
			if(m != null) {
				page = "/module/" + m.id + "/" + m.home;
			}
		}
		return page;
	}

	private static ExternalModule find(String module, List<ExternalModule> external) {
		if(module != null && external != null) {
			for(ExternalModule m : external) {
				if(module.equals(m.id)) {
					return m;
				}
			}
		}
		return null;
	}

	/*
	 * The groups that give access to an external module, as ids.  Always includes Server Owner, so the server
	 * owner can always reach the module's settings
	 */
	public static int[] groupIds(List<String> groups) {
		List<Integer> ids = new ArrayList<>();
		if(groups != null) {
			for(String g : groups) {
				int id = Authorise.getGroupId(g);
				if(id > 0 && !ids.contains(id)) {
					ids.add(id);
				}
			}
		}
		if(!ids.contains(Authorise.OWNER_ID)) {
			ids.add(0, Authorise.OWNER_ID);
		}
		int[] out = new int[ids.size()];
		for(int i = 0; i < out.length; i++) {
			out[i] = ids.get(i);
		}
		return out;
	}

	/*
	 * Core modules then external modules, in menu order, to the groups that give access to each
	 */
	private static Map<String, int[]> modules(List<ExternalModule> external) {
		if(external == null || external.isEmpty()) {
			return MODULES;
		}
		Map<String, int[]> all = new LinkedHashMap<>(MODULES);
		for(ExternalModule m : external) {
			if(!all.containsKey(m.id)) {
				all.put(m.id, groupIds(m.groups));
			}
		}
		return all;
	}

	// Where a user starts when they have not chosen, the first of these they can use
	private static final String [] DEFAULT_START = {ADMIN, ANALYSIS, WEBFORMS};

	public static boolean isModule(String name) {
		return isModule(name, null);
	}

	public static boolean isModule(String name, List<ExternalModule> external) {
		return name != null && modules(external).containsKey(name);
	}

	public static List<String> names() {
		return names(null);
	}

	public static List<String> names(List<ExternalModule> external) {
		return new ArrayList<>(modules(external).keySet());
	}

	/*
	 * True if the user's security groups give access to the module
	 */
	public static boolean allowed(String module, List<UserGroup> groups) {
		return allowed(module, groups, null);
	}

	public static boolean allowed(String module, List<UserGroup> groups, List<ExternalModule> external) {
		int [] needs = modules(external).get(module);
		if(needs == null) {
			return false;
		}
		if(needs.length == 0) {
			return true;
		}
		if(groups != null) {
			for(UserGroup g : groups) {
				for(int id : needs) {
					if(g.id == id) {
						return true;
					}
				}
			}
		}
		return false;
	}

	private static boolean hasGroup(List<UserGroup> groups, int id) {
		if(groups != null) {
			for(UserGroup g : groups) {
				if(g.id == id) {
					return true;
				}
			}
		}
		return false;
	}

	/*
	 * A list of module names separated by commas or semicolons, as stored or as typed in a spreadsheet
	 */
	public static List<String> parse(String list) {
		List<String> out = new ArrayList<>();
		if(list != null) {
			for(String s : list.split("[,;]")) {
				String m = s.trim().toLowerCase();
				if(m.length() > 0 && !out.contains(m)) {
					out.add(m);
				}
			}
		}
		return out;
	}

	public static String join(List<String> modules) {
		return modules == null || modules.isEmpty() ? null : String.join(",", modules);
	}

	/*
	 * Check the user's hidden modules and start module against their security groups, before they are saved.
	 *  - every name must be a module
	 *  - the Admin module cannot be hidden from a user with the Admin group, as they would lose the page where it is set
	 *  - the start module must be one the user's groups give access to and that is not hidden
	 * The values are normalised: hidden modules stored as a list in menu order, an empty start module as null
	 */
	public static void check(User u, ResourceBundle localisation) throws ApplicationException {
		check(u, localisation, null);
	}

	public static void check(User u, ResourceBundle localisation, List<ExternalModule> external) throws ApplicationException {

		Map<String, int[]> modules = modules(external);
		List<String> hidden = parse(u.hidden_modules);
		for(String m : hidden) {
			if(!modules.containsKey(m)) {
				throw new ApplicationException(localisation.getString("mod_unknown")
						.replace("%s1", GeneralUtilityMethods.getSafeText(m, true)).replace("%s2", String.join(", ", names(external))));
			}
		}
		if(hidden.contains(ADMIN) && hasGroup(u.groups, Authorise.ADMIN_ID)) {
			throw new ApplicationException(localisation.getString("mod_admin_hidden"));
		}
		List<String> ordered = new ArrayList<>();
		for(String m : modules.keySet()) {
			if(hidden.contains(m)) {
				ordered.add(m);
			}
		}
		u.hidden_modules = join(ordered);

		String start = u.start_module == null ? "" : u.start_module.trim().toLowerCase();
		if(start.length() == 0) {
			u.start_module = null;
		} else if(!modules.containsKey(start)) {
			throw new ApplicationException(localisation.getString("mod_unknown")
					.replace("%s1", GeneralUtilityMethods.getSafeText(start, true)).replace("%s2", String.join(", ", names(external))));
		} else if(!allowed(start, u.groups, external)) {
			throw new ApplicationException(localisation.getString("mod_start_group").replace("%s1", start));
		} else if(ordered.contains(start)) {
			throw new ApplicationException(localisation.getString("mod_start_hidden").replace("%s1", start));
		} else {
			u.start_module = start;
		}
	}

	/*
	 * The module a user starts in after logging on: their start module while their groups still allow it and it
	 * is not hidden, otherwise Admin, Analysis or Web Forms, the first they can use, otherwise the first module
	 * they can use.  Null if there is none.
	 */
	public static String landing(String startModule, String hiddenModules, List<UserGroup> groups) {
		return landing(startModule, hiddenModules, groups, null);
	}

	/*
	 * External modules are started in only while they are running
	 */
	public static String landing(String startModule, String hiddenModules, List<UserGroup> groups, List<ExternalModule> external) {
		List<ExternalModule> running = new ArrayList<>();
		if(external != null) {
			for(ExternalModule m : external) {
				if(m.running) {
					running.add(m);
				}
			}
		}
		List<String> hidden = parse(hiddenModules);
		if(startModule != null && isModule(startModule, running) && allowed(startModule, groups, running) && !hidden.contains(startModule)) {
			return startModule;
		}
		for(String m : DEFAULT_START) {
			if(allowed(m, groups) && !hidden.contains(m)) {
				return m;
			}
		}
		for(String m : names(running)) {
			if(allowed(m, groups, running) && !hidden.contains(m)) {
				return m;
			}
		}
		return null;
	}
}
