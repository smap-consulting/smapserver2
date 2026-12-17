package org.smap.sdal.managers;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.text.NumberFormat;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ResourceBundle;
import java.util.TimeZone;
import java.util.logging.Logger;

import javax.xml.XMLConstants;
import javax.xml.stream.XMLOutputFactory;
import javax.xml.stream.XMLStreamWriter;
import javax.xml.transform.OutputKeys;
import javax.xml.transform.Transformer;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.stream.StreamResult;
import javax.xml.transform.stream.StreamSource;

import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.HtmlSanitise;
import org.smap.sdal.Utilities.PdfFonts;
import org.smap.sdal.model.Codebook;
import org.smap.sdal.model.CodebookChoice;
import org.smap.sdal.model.CodebookDifference;
import org.smap.sdal.model.CodebookFormSource;
import org.smap.sdal.model.CodebookVariant;
import org.smap.sdal.model.CodebookExportFile;
import org.smap.sdal.model.CodebookExportVariable;
import org.smap.sdal.model.CodebookForm;
import org.smap.sdal.model.CodebookFrequencies;
import org.smap.sdal.model.CodebookVariable;
import org.smap.sdal.model.Condition;
import org.smap.sdal.model.Form;
import org.smap.sdal.model.Label;
import org.smap.sdal.model.Language;
import org.smap.sdal.model.MetaItem;
import org.smap.sdal.model.Option;
import org.smap.sdal.model.OptionList;
import org.smap.sdal.model.Question;
import org.smap.sdal.model.SetValue;
import org.smap.sdal.model.TableColumn;
import org.smap.sdal.model.Survey;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.itextpdf.text.BaseColor;
import com.itextpdf.text.Chunk;
import com.itextpdf.text.Document;
import com.itextpdf.text.Element;
import com.itextpdf.text.PageSize;
import com.itextpdf.text.Paragraph;
import com.itextpdf.text.Phrase;
import com.itextpdf.text.Rectangle;
import com.itextpdf.text.pdf.ColumnText;
import com.itextpdf.text.pdf.PdfAction;
import com.itextpdf.text.pdf.PdfOutline;
import com.itextpdf.text.pdf.PdfPCell;
import com.itextpdf.text.pdf.PdfPTable;
import com.itextpdf.text.pdf.PdfPageEventHelper;
import com.itextpdf.text.pdf.PdfWriter;

/*
 * Create a codebook from a survey definition.  The codebook documents each question that holds
 * data: its name, label, type, choices and the rules that apply to it.
 *
 * The same model is used for the html page (as json), the pdf and the xlsx data dictionary.
 */
public class CodebookManager {

	private static Logger log = Logger.getLogger(CodebookManager.class.getName());

	private static final String GROUP_SEP = " / ";

	private ResourceBundle localisation;
	private String tz;
	private HtmlSanitise sanitise = new HtmlSanitise();

	public CodebookManager(ResourceBundle localisation, String tz) {
		this.localisation = localisation;
		this.tz = (tz == null) ? "UTC" : tz;
	}

	public ResourceBundle getLocalisation() {
		return localisation;
	}

	public String getTz() {
		return tz;
	}

	/*
	 * Get the codebook for a survey
	 */
	public Codebook get(Connection sd, Connection cResults, String user, int sId, String language,
			boolean superUser, String basePath) throws Exception {

		SurveyManager sm = new SurveyManager(localisation, tz);
		Survey survey = sm.getById(
				sd,
				cResults,
				user,
				false,
				sId,
				true,			// full
				basePath,
				null,			// instance id
				false,			// get results
				false,			// dummy values
				true,			// property type questions such as deviceid
				false,			// soft deleted
				false,			// hrk
				"internal",		// choices in the survey, not the contents of external files
				false,			// change history
				false,			// roles
				superUser,
				null,			// geom format
				false,			// reference surveys
				false,			// only get launched
				false);			// merge default set value

		if(survey == null) {
			throw new Exception(localisation.getString("mf_nf"));
		}

		Date now = new Date();
		SimpleDateFormat df = new SimpleDateFormat("yyyy-MM-dd HH:mm z");
		df.setTimeZone(TimeZone.getTimeZone(tz));
		Codebook cb = build(survey, language, user, df.format(now));
		SimpleDateFormat iso = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ssXXX");
		iso.setTimeZone(TimeZone.getTimeZone(tz));
		cb.generatedIso = iso.format(now);
		cb.inBundle = getBundleSurveys(sd, user, sId, superUser).size() > 1;
		return cb;
	}

	/*
	 * The surveys of the bundle a survey is in that the user can see, the survey itself first and then in the
	 * order they were created.  Each is {s_id, display name}.
	 */
	public ArrayList<Object[]> getBundleSurveys(Connection sd, String user, int sId, boolean superUser) throws SQLException {
		ArrayList<Object[]> list = new ArrayList<> ();
		String sql = "select s.s_id, s.display_name from survey s, users u, user_project up, project p "
				+ "where u.id = up.u_id and p.id = up.p_id and s.p_id = up.p_id and u.ident = ? and p.o_id = u.o_id "
				+ "and not s.deleted "
				+ "and s.group_survey_ident = (select group_survey_ident from survey where s_id = ?) "
				+ (superUser ? "" : GeneralUtilityMethods.getSurveyRBAC())
				+ "order by (s.s_id = ?) desc, s.s_id";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			int idx = 1;
			pstmt.setString(idx++, user);
			pstmt.setInt(idx++, sId);
			if(!superUser) {
				pstmt.setString(idx++, user);
			}
			pstmt.setInt(idx++, sId);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				list.add(new Object[] {rs.getInt(1), rs.getString(2)});
			}
		}
		return list;
	}

	/*
	 * A codebook for the whole bundle the survey is in: the questions of each survey the user can see, merged by the
	 * column they are stored in, as the surveys of a bundle share their records.  Each question says which surveys
	 * include it.  It is shown as most of those surveys have it, and the surveys where it differs are listed with
	 * what is different.  Each choice says which surveys offer it, when not all of them do.
	 */
	public Codebook getBundle(Connection sd, Connection cResults, String user, int sId, String language,
			boolean superUser, String basePath) throws Exception {

		ArrayList<Object[]> surveys = getBundleSurveys(sd, user, sId, superUser);
		ArrayList<Codebook> books = new ArrayList<> ();
		for(Object[] bs : surveys) {
			books.add(get(sd, cResults, user, (int) bs[0], language, superUser, basePath));
		}
		if(books.isEmpty()) {
			throw new Exception(localisation.getString("mf_nf"));
		}

		int total = 0;
		String groupIdent = GeneralUtilityMethods.getGroupSurveyIdent(sd, sId);
		try (PreparedStatement pstmt = sd.prepareStatement(
				"select count(*) from survey where group_survey_ident = ? and not deleted")) {
			pstmt.setString(1, groupIdent);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				total = rs.getInt(1);
			}
		}
		String bundleName = null;
		try (PreparedStatement pstmt = sd.prepareStatement("select display_name from survey where ident = ?")) {
			pstmt.setString(1, groupIdent);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				bundleName = rs.getString(1);
			}
		}

		Codebook m = mergeBundle(books);
		m.bundleName = bundleName == null ? m.surveyName : bundleName;
		m.bundleOmitted = Math.max(0, total - books.size());
		return m;
	}

	/*
	 * Merge the codebooks of the surveys of a bundle, the first being the survey that was opened
	 */
	public Codebook mergeBundle(ArrayList<Codebook> books) {

		Codebook m = books.get(0);
		m.bundle = true;
		m.inBundle = books.size() > 1;
		m.bundleSurveys = new ArrayList<> ();
		ArrayList<String> projects = new ArrayList<> ();
		for(Codebook b : books) {
			m.bundleSurveys.add(b.surveyName);
			if(b.project != null && !projects.contains(b.project)) {
				projects.add(b.project);		// The surveys of a bundle can be in different projects
			}
			for(String l : b.languages) {
				if(!m.languages.contains(l)) {
					m.languages.add(l);
				}
			}
		}

		m.project = String.join(", ", projects);

		// Preloads and other meta data, each once
		ArrayList<String> metaNames = new ArrayList<> ();
		for(CodebookVariable v : m.meta) {
			metaNames.add(v.name);
		}
		for(int i = 1; i < books.size(); i++) {
			for(CodebookVariable v : books.get(i).meta) {
				if(!metaNames.contains(v.name)) {
					metaNames.add(v.name);
					m.meta.add(v);
				}
			}
		}

		/*
		 * Forms are matched by their table, questions by their column
		 * versions holds each survey's copy of a question, keyed by the question in the merged codebook
		 */
		LinkedHashMap<String, CodebookForm> forms = new LinkedHashMap<> ();
		HashMap<CodebookVariable, ArrayList<Object[]>> versions = new HashMap<> ();	// {survey name, variable}
		HashMap<String, CodebookVariable> byKey = new HashMap<> ();

		for(Codebook b : books) {
			for(CodebookForm f : b.forms) {
				String formKey = f.tableName == null ? f.name : f.tableName;
				CodebookForm mf = forms.get(formKey);
				if(mf == null) {
					mf = f;
					mf.sources = new ArrayList<> ();
					mf.surveys = new ArrayList<> ();
					ArrayList<CodebookVariable> own = new ArrayList<> (f.variables);
					mf.variables = new ArrayList<> ();
					forms.put(formKey, mf);
					for(CodebookVariable v : own) {
						addVersion(mf, formKey, v, b.surveyName, -1, versions, byKey);
					}
				} else {
					int last = -1;		// Where the previous question of this survey is, so a new one goes after it
					for(CodebookVariable v : f.variables) {
						CodebookVariable existing = byKey.get(varKey(formKey, v));
						if(existing != null) {
							versions.get(existing).add(new Object[] {b.surveyName, v});
							last = mf.variables.indexOf(existing);
						} else {
							addVersion(mf, formKey, v, b.surveyName, last + 1, versions, byKey);
							last = last + 1;
						}
					}
				}
				mf.sources.add(new CodebookFormSource(b.surveyId, b.surveyIdent, f.formId, f.parentFormId));
				mf.surveys.add(b.surveyName);
			}
		}

		m.forms = new ArrayList<> (forms.values());
		m.variableCount = 0;
		for(CodebookVariable v : m.meta) {
			v.number = ++m.variableCount;
		}
		for(CodebookForm f : m.forms) {
			for(CodebookVariable v : f.variables) {
				v.number = ++m.variableCount;
				mergeVersions(v, versions.get(v));
			}
		}
		return m;
	}

	private String varKey(String formKey, CodebookVariable v) {
		return formKey + "|" + (v.columnName != null ? v.columnName : v.name);
	}

	private void addVersion(CodebookForm mf, String formKey, CodebookVariable v, String survey, int at,
			HashMap<CodebookVariable, ArrayList<Object[]>> versions, HashMap<String, CodebookVariable> byKey) {
		CodebookVariable mv = copyVariable(v);
		if(at < 0 || at > mf.variables.size()) {
			mf.variables.add(mv);
		} else {
			mf.variables.add(at, mv);
		}
		ArrayList<Object[]> list = new ArrayList<> ();
		list.add(new Object[] {survey, v});
		versions.put(mv, list);
		byKey.put(varKey(formKey, v), mv);
	}

	private CodebookVariable copyVariable(CodebookVariable v) {
		Gson gson = new Gson();
		CodebookVariable c = gson.fromJson(gson.toJson(v), CodebookVariable.class);
		c.columnName = v.columnName;		// Not serialised
		c.compressed = v.compressed;
		if(v.choices != null && c.choices != null) {
			for(int i = 0; i < v.choices.size() && i < c.choices.size(); i++) {
				c.choices.get(i).columnName = v.choices.get(i).columnName;
			}
		}
		return c;
	}

	// The properties compared between surveys, in the order differences are listed
	private static final String[] COMPARED = {"label", "hint", "type", "listName", "required", "relevance", "constraint",
			"constraintMessage", "calculation", "defaultValue", "readOnly", "choiceFilter", "choicesSource", "pii"};

	private String property(CodebookVariable v, String field) {
		switch(field) {
			case "label": return v.label;
			case "hint": return v.hint;
			case "type": return v.type;
			case "listName": return v.listName;
			case "required": return v.required;
			case "relevance": return v.relevance;
			case "constraint": return v.constraint;
			case "constraintMessage": return v.constraintMessage;
			case "calculation": return v.calculation;
			case "defaultValue": return v.defaultValue;
			case "readOnly": return v.readOnly;
			case "choiceFilter": return v.choiceFilter;
			case "choicesSource": return v.choicesSource;
			case "pii": return v.pii;
			default: return null;
		}
	}

	private static String norm(String s) {
		return (s == null || s.trim().length() == 0) ? null : s.trim();
	}

	/*
	 * Show a question as most of the surveys that include it have it, and list the others with what differs
	 * The list name is compared but not reported if it is the only difference, as surveys often name the same choices
	 * differently
	 */
	private void mergeVersions(CodebookVariable mv, ArrayList<Object[]> list) {

		mv.surveys = new ArrayList<> ();
		LinkedHashMap<String, ArrayList<Object[]>> bySignature = new LinkedHashMap<> ();
		for(Object[] o : list) {
			mv.surveys.add((String) o[0]);
			CodebookVariable v = (CodebookVariable) o[1];
			StringBuilder sig = new StringBuilder();
			for(String f : COMPARED) {
				if(!f.equals("listName")) {
					sig.append(norm(property(v, f))).append('\u0001');
				}
			}
			bySignature.computeIfAbsent(sig.toString(), k -> new ArrayList<> ()).add(o);
		}

		// The most common version, the first survey's when they are equally common
		ArrayList<Object[]> common = null;
		for(ArrayList<Object[]> g : bySignature.values()) {
			if(common == null || g.size() > common.size()) {
				common = g;
			}
		}
		CodebookVariable rep = (CodebookVariable) common.get(0)[1];
		mv.label = rep.label;
		mv.hint = rep.hint;
		mv.type = rep.type;
		mv.format = rep.format;
		mv.hidden = rep.hidden;
		mv.listName = rep.listName;
		mv.required = rep.required;
		mv.relevance = rep.relevance;
		mv.constraint = rep.constraint;
		mv.constraintMessage = rep.constraintMessage;
		mv.calculation = rep.calculation;
		mv.defaultValue = rep.defaultValue;
		mv.readOnly = rep.readOnly;
		mv.choiceFilter = rep.choiceFilter;
		mv.choicesSource = rep.choicesSource;
		mv.pii = rep.pii;

		for(ArrayList<Object[]> g : bySignature.values()) {
			if(g == common) {
				continue;
			}
			CodebookVariable other = (CodebookVariable) g.get(0)[1];
			CodebookVariant variant = new CodebookVariant();
			for(Object[] o : g) {
				variant.surveys.add((String) o[0]);
			}
			for(String f : COMPARED) {
				if(f.equals("listName")) {
					continue;
				}
				String a = norm(property(rep, f));
				String b = norm(property(other, f));
				if(a == null ? b != null : !a.equals(b)) {
					variant.differences.add(new CodebookDifference(f, b));
				}
			}
			if(mv.variants == null) {
				mv.variants = new ArrayList<> ();
			}
			mv.variants.add(variant);
		}

		mergeChoices(mv, list, rep);
	}

	/*
	 * Every choice offered by any of the surveys, matched by value, in the order of the most common version then
	 * the others
	 */
	private void mergeChoices(CodebookVariable mv, ArrayList<Object[]> list, CodebookVariable rep) {

		ArrayList<Object[]> withChoices = new ArrayList<> ();
		for(Object[] o : list) {
			if(((CodebookVariable) o[1]).choices != null) {
				withChoices.add(o);
			}
		}
		if(withChoices.isEmpty()) {
			mv.choices = null;
			return;
		}

		LinkedHashMap<String, CodebookChoice> merged = new LinkedHashMap<> ();
		HashMap<String, ArrayList<String>> offeredBy = new HashMap<> ();
		HashMap<String, LinkedHashMap<String, ArrayList<String>>> labels = new HashMap<> ();		// value: label: surveys

		ArrayList<Object[]> ordered = new ArrayList<> ();
		for(Object[] o : withChoices) {
			if(o[1] == rep) {
				ordered.add(0, o);
			} else {
				ordered.add(o);
			}
		}
		for(Object[] o : ordered) {
			String survey = (String) o[0];
			for(CodebookChoice c : ((CodebookVariable) o[1]).choices) {
				if(!merged.containsKey(c.value)) {
					CodebookChoice mc = new CodebookChoice(c.value, c.label);
					mc.columnName = c.columnName;
					merged.put(c.value, mc);
				}
				offeredBy.computeIfAbsent(c.value, k -> new ArrayList<> ()).add(survey);
				labels.computeIfAbsent(c.value, k -> new LinkedHashMap<> ())
					.computeIfAbsent(c.label == null ? "" : c.label, k -> new ArrayList<> ()).add(survey);
			}
		}

		// Order the surveys as the bundle orders them
		ArrayList<String> order = new ArrayList<> ();
		for(Object[] o : list) {
			order.add((String) o[0]);
		}

		mv.choices = new ArrayList<> ();
		for(CodebookChoice mc : merged.values()) {
			ArrayList<String> by = offeredBy.get(mc.value);
			if(by.size() < withChoices.size()) {
				by.sort((x, y) -> order.indexOf(x) - order.indexOf(y));
				mc.surveys = by;
			}
			LinkedHashMap<String, ArrayList<String>> ls = labels.get(mc.value);
			if(ls.size() > 1) {
				// The label most surveys use is the choice's label, the others are listed with their surveys
				String main = null;
				for(Map.Entry<String, ArrayList<String>> e : ls.entrySet()) {
					if(main == null || e.getValue().size() > ls.get(main).size()) {
						main = e.getKey();
					}
				}
				mc.label = main;
				mc.otherLabels = new ArrayList<> ();
				for(Map.Entry<String, ArrayList<String>> e : ls.entrySet()) {
					if(!e.getKey().equals(main)) {
						mc.otherLabels.add(e.getKey() + " (" + String.join(", ", e.getValue()) + ")");
					}
				}
			}
			mv.choices.add(mc);
		}
	}

	/*
	 * Build the codebook from a survey that has already been loaded
	 */
	public Codebook build(Survey s, String language, String user, String generated) {

		Codebook cb = new Codebook();
		cb.surveyId = s.surveyData.id;
		cb.surveyName = s.surveyData.displayName;
		cb.surveyIdent = s.surveyData.ident;
		cb.version = s.surveyData.version;
		cb.project = s.surveyData.projectName;
		cb.basedOn = s.surveyData.basedOn;
		cb.generated = generated;
		cb.generatedBy = user;

		/*
		 * Language
		 * Labels are held in the same order as the survey languages
		 */
		int languageIdx = getLanguageIdx(s, language);
		ArrayList<Language> languages = s.surveyData.languages;
		if(languages != null) {
			for(Language l : languages) {
				if(!l.deleted) {
					cb.languages.add(l.name);
				}
			}
			if(languageIdx < languages.size()) {
				cb.language = languages.get(languageIdx).name;
				cb.rtl = languages.get(languageIdx).rtl;
			}
		}

		/*
		 * Preloads
		 */
		if(s.surveyData.meta != null) {
			for(MetaItem mi : s.surveyData.meta) {
				if(mi.isPreload) {
					CodebookVariable v = new CodebookVariable();
					v.number = ++cb.variableCount;
					v.name = mi.name;
					v.type = (mi.sourceParam != null) ? mi.sourceParam : mi.type;
					v.label = plain(mi.display_name);
					if(v.label != null && v.label.equals(v.type)) {
						v.label = null;			// The display name defaults to the type, which says nothing more
					}
					v.format = getFormat(v.type);
					v.hidden = true;
					v.columnName = mi.columnName;
					cb.meta.add(v);
				}
			}
		}

		/*
		 * Every submission has a unique identifier, and a name when the survey defines one
		 */
		CodebookVariable id = new CodebookVariable();
		id.number = ++cb.variableCount;
		id.name = "instanceID";
		id.type = "text";
		id.format = localisation.getString("cbk_f_instanceid");
		id.hidden = true;
		cb.meta.add(id);

		String instanceName = empty(s.surveyData.instanceNameDefn);
		if(instanceName != null) {
			CodebookVariable in = new CodebookVariable();
			in.number = ++cb.variableCount;
			in.name = "instanceName";
			in.type = "calculate";
			in.format = localisation.getString("cbk_f_instancename");
			in.calculation = instanceName;
			in.hidden = true;
			cb.meta.add(in);
		}

		Form main = s.getFirstForm();
		if(main != null) {
			addForm(cb, s, main, null, null, languageIdx);
		}

		return cb;
	}

	/*
	 * Add a form and then, in order, the repeats that it contains
	 */
	private void addForm(Codebook cb, Survey s, Form form, Form parent, Question repeat, int languageIdx) {

		CodebookForm cf = new CodebookForm();
		cf.name = form.name;
		cf.formId = form.id;
		cf.parentFormId = form.parentform;
		cf.tableName = form.tableName;
		if(parent != null && repeat != null) {
			cf.parentForm = parent.name;
			cf.repeatName = repeat.name;
			cf.repeatLabel = getLabel(repeat, languageIdx).text;
			cf.repeatCount = empty(repeat.calculation);
			cf.repeatRelevance = empty(repeat.relevant);
		}
		cb.forms.add(cf);

		ArrayList<String> groups = new ArrayList<> ();
		ArrayList<Question> repeats = new ArrayList<> ();
		ArrayList<Form> subForms = new ArrayList<> ();

		for(Question q : form.questions) {
			if(q.soft_deleted || q.type == null) {
				continue;
			}
			if(q.type.equals("begin group")) {
				String l = getLabel(q, languageIdx).text;
				groups.add((l == null || l.length() == 0) ? q.name : l);
				continue;
			} else if(q.type.equals("end group")) {
				if(groups.size() > 0) {
					groups.remove(groups.size() - 1);
				}
				continue;
			} else if(q.type.equals("begin repeat")) {
				Form sub = s.getSubFormQId(form, q.id);
				if(sub != null) {
					repeats.add(q);
					subForms.add(sub);
				}
				continue;
			}

			if(holdsData(q)) {
				CodebookVariable v = getVariable(s, q, languageIdx);
				v.number = ++cb.variableCount;
				v.group = groups.size() > 0 ? String.join(GROUP_SEP, groups) : null;
				cf.variables.add(v);
			}
		}

		for(int i = 0; i < subForms.size(); i++) {
			addForm(cb, s, subForms.get(i), form, repeats.get(i), languageIdx);
		}
	}

	/*
	 * Return true if the question holds data
	 * The rules follow those used to create the results tables, notes are left out as they never have a value,
	 * server calculations are included as they are part of the data that is exported
	 */
	public static boolean holdsData(Question q) {
		String type = q.type;
		if(type == null) {
			return false;
		}
		if(type.equals("server_calculate")) {
			return true;
		}
		if(q.source == null) {
			return false;
		}
		if(type.equals("note") || type.equals("chart") || type.equals("pdf_field")
				|| type.startsWith("begin ") || type.startsWith("end ")) {
			return false;
		}
		if(q.name == null || GeneralUtilityMethods.isMetaQuestion(q.name)) {
			return false;
		}
		if("_hrk".equals(q.columnName)) {
			return false;
		}
		return true;
	}

	private CodebookVariable getVariable(Survey s, Question q, int languageIdx) {

		CodebookVariable v = new CodebookVariable();
		Label label = getLabel(q, languageIdx);

		v.name = q.name;
		v.label = label.text;
		v.hint = label.hint;
		v.type = getType(q);
		v.columnName = q.columnName;
		v.compressed = q.compressed;
		if(q.isSelect()) {
			v.listName = q.list_name;
		}
		v.format = getFormat(v.type);
		v.hidden = !q.visible || q.propertyType || q.type.equals("server_calculate")
				|| v.type.equals(GeneralUtilityMethods.BACKGROUND_GEOPOINT);

		if(q.required) {
			v.required = isExpression(q.required_expression) ? q.required_expression : "yes";
		}
		if(q.readonly) {
			v.readOnly = isExpression(q.readonly_expression) ? q.readonly_expression : "yes";
		}
		v.relevance = empty(q.relevant);
		v.constraint = empty(q.constraint);
		v.constraintMessage = (label.constraint_msg != null) ? label.constraint_msg : plain(q.constraint_msg);
		v.calculation = getCalculation(q);
		v.defaultValue = getDefault(q);
		v.choiceFilter = empty(q.choice_filter);
		v.appearance = empty(q.appearance);
		v.parameters = empty(GeneralUtilityMethods.convertParametersToString(q.paramArray));
		v.pii = empty(q.pii);

		if(q.isSelect()) {
			v.choicesSource = getChoicesSource(q);
			if(v.choicesSource == null) {
				v.choices = getChoices(s, q, languageIdx);
			}
		}
		return v;
	}

	/*
	 * Get the type as it would be written in an XLSForm
	 */
	private String getType(Question q) {
		String type;
		if(q.type.equals("string") && !q.visible) {
			type = "calculate";
		} else if(q.type.equals("string")) {
			type = "text";
		} else if(q.type.equals("select1")) {
			type = "select_one";
		} else if(q.type.equals("select")) {
			type = "select_multiple";
		} else if(q.type.equals("int")) {
			type = "integer";
		} else if(GeneralUtilityMethods.isBackgroundGeopoint(q.type, q.visible, q.trigger, q.calculation)) {
			type = GeneralUtilityMethods.BACKGROUND_GEOPOINT;
		} else if(q.propertyType && q.source_param != null) {
			type = q.source_param;
		} else {
			type = q.type;
		}
		return type;
	}

	/*
	 * Describe what the value of a question holds, null if there is nothing useful to say
	 */
	private String getFormat(String type) {
		if(type == null) {
			return null;
		}
		String key;
		switch(type) {
			case "text":
			case "string": key = "cbk_f_text"; break;
			case "integer":
			case "int": key = "cbk_f_integer"; break;
			case "decimal": key = "cbk_f_decimal"; break;
			case "date": key = "cbk_f_date"; break;
			case "today": key = "cbk_f_today"; break;
			case "time": key = "cbk_f_time"; break;
			case "dateTime": key = "cbk_f_datetime"; break;
			case "geopoint": key = "cbk_f_geopoint"; break;
			case "geoshape":
			case "geopolygon": key = "cbk_f_geoshape"; break;
			case "geotrace":
			case "geolinestring": key = "cbk_f_geotrace"; break;
			case "geocompound": key = "cbk_f_geocompound"; break;
			case GeneralUtilityMethods.BACKGROUND_GEOPOINT: key = "cbk_f_background_geopoint"; break;
			case "image": key = "cbk_f_image"; break;
			case "audio": key = "cbk_f_audio"; break;
			case "video": key = "cbk_f_video"; break;
			case "file": key = "cbk_f_file"; break;
			case "barcode": key = "cbk_f_barcode"; break;
			case "range": key = "cbk_f_range"; break;
			case "acknowledge": key = "cbk_f_acknowledge"; break;
			case "rank": key = "cbk_f_rank"; break;
			case "calculate": key = "cbk_f_calculate"; break;
			case "server_calculate": key = "cbk_f_server_calculate"; break;
			case "conversation": key = "cbk_f_conversation"; break;
			case "audit": key = "cbk_f_audit"; break;
			case "start": key = "cbk_f_start"; break;
			case "end": key = "cbk_f_end"; break;
			case "deviceid": key = "cbk_f_deviceid"; break;
			case "start-geopoint": key = "cbk_f_start_geopoint"; break;
			case "username": key = "cbk_f_username"; break;
			case "phonenumber": key = "cbk_f_phonenumber"; break;
			case "simserial": key = "cbk_f_simserial"; break;
			case "subscriberid": key = "cbk_f_subscriberid"; break;
			default: key = null;
		}
		return key == null ? null : localisation.getString(key);
	}

	private String getCalculation(Question q) {
		if(q.server_calculation != null) {
			if(q.server_calculation.hasConditions()) {
				StringBuilder sb = new StringBuilder();
				for(Condition c : q.server_calculation.getConditions()) {
					if(sb.length() > 0) {
						sb.append("; ");
					}
					sb.append(c.condition).append(" → ").append(c.value);
				}
				return sb.toString();
			} else {
				return empty(q.server_calculation.getExpression());
			}
		}
		return empty(q.calculation);
	}

	private String getDefault(Question q) {
		if(q.defaultanswer != null && q.defaultanswer.trim().length() > 0) {
			return q.defaultanswer;
		}
		if(q.setValues != null) {
			for(SetValue sv : q.setValues) {
				if(sv.event != null && sv.event.contains(SetValue.START)) {
					return empty(sv.value);
				}
			}
		}
		return null;
	}

	/*
	 * Where choices come from if they are not in the survey
	 */
	private String getChoicesSource(Question q) {
		if(q.appearance != null) {
			int idx = q.appearance.indexOf("search(");
			if(idx >= 0) {
				int end = q.appearance.indexOf(')', idx);
				return (end > idx) ? q.appearance.substring(idx, end + 1) : q.appearance.substring(idx);
			}
		}
		if(q.external_choices) {
			return (q.external_table != null) ? q.external_table : "external";
		}
		return null;
	}

	private ArrayList<CodebookChoice> getChoices(Survey s, Question q, int languageIdx) {
		ArrayList<CodebookChoice> choices = new ArrayList<> ();
		OptionList ol = (q.list_name == null) ? null : s.surveyData.optionLists.get(q.list_name);
		if(ol != null && ol.options != null) {
			for(Option o : ol.options) {
				if(o.externalFile) {
					continue;
				}
				String text = null;
				if(o.labels != null && languageIdx < o.labels.size() && o.labels.get(languageIdx) != null) {
					text = plain(o.labels.get(languageIdx).text);
				}
				if(text == null || text.length() == 0) {
					text = plain(o.defLabel);
				}
				CodebookChoice choice = new CodebookChoice(o.value, text);
				choice.columnName = (o.columnName != null) ? o.columnName : o.value;
				choices.add(choice);
			}
		}
		return choices;
	}

	/*
	 * Get the label in the codebook language with the markup removed
	 */
	private Label getLabel(Question q, int languageIdx) {
		Label out = new Label();
		if(q.labels != null && languageIdx < q.labels.size() && q.labels.get(languageIdx) != null) {
			Label l = q.labels.get(languageIdx);
			out.text = plain(l.text);
			out.hint = plain(l.hint);
			out.constraint_msg = plain(l.constraint_msg);
		}
		return out;
	}

	/*
	 * Get the index of the language to use, if it is not found use the default language and then the first
	 */
	private int getLanguageIdx(Survey s, String language) {
		ArrayList<Language> languages = s.surveyData.languages;
		if(languages == null || languages.isEmpty()) {
			return 0;
		}
		for(String l : new String[] {language, s.surveyData.def_lang}) {
			if(l != null) {
				for(int i = 0; i < languages.size(); i++) {
					if(l.equals(languages.get(i).name) && !languages.get(i).deleted) {
						return i;
					}
				}
			}
		}
		for(int i = 0; i < languages.size(); i++) {
			if(!languages.get(i).deleted) {
				return i;
			}
		}
		return 0;
	}

	private String plain(String in) {
		return empty(sanitise.toPlainText(in));
	}

	private boolean isExpression(String in) {
		return in != null && in.trim().length() > 0
				&& !in.trim().equals("yes") && !in.trim().equals("true()") && !in.trim().equals("true");
	}

	private static String empty(String in) {
		return (in == null || in.trim().length() == 0) ? null : in;
	}

	/*
	 * ----------------------------------------------------------------------------------------
	 * PDF
	 */

	private static final float FONT_SIZE = 9;
	private static final float SMALL_SIZE = 7.5f;
	private static final BaseColor HEADER_BG = new BaseColor(0xe8, 0xec, 0xf1);
	private static final BaseColor GROUP_BG = new BaseColor(0xf5, 0xf6, 0xf8);
	private static final BaseColor MUTED = new BaseColor(0x55, 0x5b, 0x66);

	public void writePdf(Codebook cb, OutputStream os, boolean landscape) throws Exception {
		writePdf(cb, null, os, landscape);
	}

	/*
	 * The pdf, with frequencies when fr is not null
	 */
	public void writePdf(Codebook cb, CodebookFrequencies fr, OutputStream os, boolean landscape) throws Exception {

		Rectangle size = landscape ? PageSize.A4.rotate() : PageSize.A4;
		Document document = new Document(size, 36, 36, 36, 48);
		PdfWriter writer = PdfWriter.getInstance(document, os);
		writer.setPageEvent(new Footer(cb.surveyName + " - " + localisation.getString("cbk_title")));
		writer.setViewerPreferences(PdfWriter.PageModeUseOutlines);

		document.addTitle(cb.surveyName + " - " + localisation.getString("cbk_title"));
		document.open();

		/*
		 * Title and study details
		 */
		bundleSize = cb.bundle && cb.bundleSurveys != null ? cb.bundleSurveys.size() : 0;
		PdfPTable title = textBlock(localisation.getString("cbk_title") + ": "
				+ (cb.bundle ? localisation.getString("cbk_bundle") + " " + cb.bundleName : cb.surveyName), true, 16);
		title.setSpacingAfter(8);
		document.add(title);

		PdfPTable study = new PdfPTable(new float[] {1, 3});
		study.setWidthPercentage(60);
		study.setHorizontalAlignment(Element.ALIGN_LEFT);
		if(cb.bundle) {
			addStudyRow(study, "cbk_bundle", cb.bundleName);
			addStudyRow(study, "cbk_bundle_surveys", String.join(", ", cb.bundleSurveys));
		} else {
			addStudyRow(study, "cbk_survey", cb.surveyName);
			addStudyRow(study, "cbk_ident", cb.surveyIdent);
			addStudyRow(study, "cbk_version", String.valueOf(cb.version));
		}
		addStudyRow(study, "cbk_project", cb.project);
		addStudyRow(study, "cbk_language", cb.language);
		addStudyRow(study, "cbk_languages", String.join(", ", cb.languages));
		addStudyRow(study, "cbk_count", String.valueOf(cb.variableCount));
		addStudyRow(study, "cbk_generated", cb.generated);
		addStudyRow(study, "cbk_by", cb.generatedBy);
		if(fr != null) {
			addStudyRow(study, "cbk_freq_records", count(fr.records));
			if(fr.latest != null) {
				addStudyRow(study, "cbk_freq_latest", fr.latest);
			}
			if(fr.counted != null) {
				addStudyRow(study, "cbk_freq_counted", fr.counted);
			}
		}
		document.add(study);

		Paragraph missing = new Paragraph(PdfFonts.getPhrase(localisation.getString("cbk_missing"), false, FONT_SIZE));
		missing.setSpacingBefore(6);
		missing.setSpacingAfter(fr == null ? 10 : 2);
		document.add(missing);
		if(cb.bundle) {
			String bn = localisation.getString("cbk_bundle_note");
			if(cb.bundleOmitted > 0) {
				bn += " " + localisation.getString("cbk_omitted").replace("%s1", String.valueOf(cb.bundleOmitted));
			}
			Paragraph bp = new Paragraph(PdfFonts.getPhrase(bn, false, FONT_SIZE));
			bp.setSpacingAfter(fr == null ? 10 : 2);
			document.add(bp);
		}
		if(fr != null) {
			Paragraph note = new Paragraph(PdfFonts.getPhrase(frequencyNote(fr), false, FONT_SIZE));
			note.setSpacingAfter(10);
			document.add(note);
		}

		/*
		 * Variables
		 */
		PdfOutline root = writer.getRootOutline();
		int dest = 0;
		if(cb.meta.size() > 0) {
			String heading = localisation.getString("cbk_meta");
			addHeading(document, writer, root, heading, "cbk" + dest++);
			document.add(getVariableTable(cb.meta, landscape,
					frequencies(fr, cb.forms.isEmpty() ? null : cb.forms.get(0).name)));
		}
		for(CodebookForm f : cb.forms) {
			String heading;
			if(f.repeatName == null) {
				heading = localisation.getString("cbk_form") + ": " + f.name;
			} else {
				heading = localisation.getString("cbk_repeat") + ": "
						+ (f.repeatLabel != null ? f.repeatLabel + " (" + f.repeatName + ")" : f.repeatName);
			}
			addHeading(document, writer, root, heading, "cbk" + dest++);
			if(f.surveys != null && f.surveys.size() < bundleSize) {
				PdfPTable p = textBlock(localisation.getString("cbk_in_surveys") + ": " + String.join(", ", f.surveys), false, SMALL_SIZE);
				p.setSpacingAfter(4);
				document.add(p);
			}
			if(f.repeatName != null) {
				StringBuilder sb = new StringBuilder();
				sb.append(localisation.getString("cbk_in_form")).append(": ").append(f.parentForm);
				if(f.repeatCount != null) {
					sb.append("    ").append(localisation.getString("cbk_repeat_count")).append(": ").append(f.repeatCount);
				}
				if(f.repeatRelevance != null) {
					sb.append("    ").append(localisation.getString("cbk_relevance")).append(": ").append(f.repeatRelevance);
				}
				PdfPTable p = textBlock(sb.toString(), false, SMALL_SIZE);
				p.setSpacingAfter(4);
				document.add(p);
			}
			CodebookFrequencies.Form ff = frequencyForm(fr, f.name);
			if(ff != null) {
				String key = (f.repeatName == null) ? "cbk_freq_records" : "cbk_freq_rows";
				PdfPTable p = textBlock(localisation.getString(key) + ": " + count(ff.rows), false, SMALL_SIZE);
				p.setSpacingAfter(4);
				document.add(p);
			}
			if(f.variables.size() > 0) {
				document.add(getVariableTable(f.variables, landscape, frequencies(fr, f.name)));
			}
		}

		document.close();
	}

	private void addHeading(Document document, PdfWriter writer, PdfOutline root, String heading, String dest) throws Exception {
		// Keep a heading with the start of its table
		if(writer.getVerticalPosition(true) - document.bottom() < 120) {
			document.newPage();
		}
		Phrase ph = PdfFonts.getPhrase(heading, true, 12);
		Chunk anchor = new Chunk("\u200b");
		anchor.setLocalDestination(dest);
		ph.add(0, anchor);
		PdfPTable t = textBlock(ph, heading);
		t.setSpacingBefore(6);
		t.setSpacingAfter(4);
		document.add(t);
		new PdfOutline(root, PdfAction.gotoLocalPage(dest, false), heading);
	}

	private void addStudyRow(PdfPTable t, String key, String value) {
		PdfPCell k = new PdfPCell(PdfFonts.getPhrase(localisation.getString(key), true, FONT_SIZE));
		k.setBackgroundColor(HEADER_BG);
		k.setBorderColor(BaseColor.LIGHT_GRAY);
		t.addCell(k);
		PdfPCell v = new PdfPCell(PdfFonts.getPhrase(value == null ? "" : value, false, FONT_SIZE));
		v.setBorderColor(BaseColor.LIGHT_GRAY);
		setDirection(v, value);
		t.addCell(v);
	}

	private PdfPTable getVariableTable(ArrayList<CodebookVariable> variables, boolean landscape,
			HashMap<String, CodebookFrequencies.Variable> freq) throws Exception {

		float [] widths = landscape ? new float[] {4, 16, 34, 24, 22} : new float[] {5, 18, 30, 25, 22};
		PdfPTable t = new PdfPTable(widths);
		t.setWidthPercentage(100);
		t.setHeaderRows(1);

		for(String key : new String[] {"cbk_no", "cbk_variable", "cbk_question", "cbk_values", "cbk_rules"}) {
			PdfPCell c = new PdfPCell(PdfFonts.getPhrase(localisation.getString(key), true, FONT_SIZE));
			c.setBackgroundColor(HEADER_BG);
			c.setBorderColor(BaseColor.LIGHT_GRAY);
			c.setPadding(4);
			t.addCell(c);
		}

		String lastGroup = null;
		for(CodebookVariable v : variables) {

			// Group heading row
			if(v.group != null && !v.group.equals(lastGroup)) {
				PdfPCell g = new PdfPCell(PdfFonts.getPhrase(localisation.getString("cbk_group") + ": " + v.group, true, SMALL_SIZE));
				setDirection(g, v.group);
				g.setColspan(5);
				g.setBackgroundColor(GROUP_BG);
				g.setBorderColor(BaseColor.LIGHT_GRAY);
				g.setPadding(3);
				t.addCell(g);
			}
			lastGroup = v.group;

			t.addCell(cell(String.valueOf(v.number), false));

			// Variable: name and type
			PdfPCell vc = cell(v.name, true);
			vc.addElement(small(v.type + (v.listName != null ? " (" + v.listName + ")" : "")));
			t.addCell(vc);

			// Question: label and hint
			PdfPCell qc = cell(v.label, false);
			if(v.hint != null) {
				qc.addElement(small(v.hint));
			}
			if(v.hidden) {
				qc.addElement(small(localisation.getString("cbk_hidden")));
			}
			for(String line : bundleLines(v)) {
				qc.addElement(small(line));
			}
			setDirection(qc, v.label, v.hint);
			t.addCell(qc);

			// Values
			CodebookFrequencies.Variable fv = (freq == null) ? null : freq.get(v.name);
			PdfPCell valc = emptyCell();
			if(v.choices != null) {
				if(v.choices.isEmpty()) {
					valc.addElement(small(localisation.getString("cbk_no_choices")));
				}
				for(CodebookChoice c : v.choices) {
					String text = c.value + " = " + (c.label == null ? "" : c.label);
					CodebookFrequencies.Choice fc = frequencyChoice(fv, c.value);
					if(fc != null) {
						text += "   " + countPercent(fc.count, fc.percent);
					}
					valc.addElement(new Paragraph(PdfFonts.getPhrase(text, false, SMALL_SIZE)));
					if(c.surveys != null) {
						valc.addElement(small("    " + localisation.getString("cbk_only_in") + ": " + String.join(", ", c.surveys)));
					}
					if(c.otherLabels != null) {
						valc.addElement(small("    " + localisation.getString("cbk_also_label") + ": " + String.join("; ", c.otherLabels)));
					}
					setDirection(valc, c.label);
				}
			} else if(v.choicesSource != null) {
				valc.addElement(small(localisation.getString("cbk_choices_from") + ": " + v.choicesSource));
			} else if(v.format != null) {
				valc.addElement(new Paragraph(PdfFonts.getPhrase(v.format, false, SMALL_SIZE)));
			}
			if("select_multiple".equals(v.type)) {
				valc.addElement(small(localisation.getString("cbk_multiple")));
			}
			if(fv != null) {
				for(String line : frequencyLines(fv)) {
					valc.addElement(small(line));
				}
			}
			t.addCell(valc);

			// Rules
			PdfPCell rc = emptyCell();
			addRule(rc, "cbk_required", v.required);
			addRule(rc, "cbk_relevance", v.relevance);
			addRule(rc, "cbk_constraint", v.constraint);
			if(v.constraint != null) {
				addRule(rc, "cbk_constraint_msg", v.constraintMessage);
			}
			addRule(rc, "cbk_calculation", v.calculation);
			addRule(rc, "cbk_default", v.defaultValue);
			addRule(rc, "cbk_readonly", v.readOnly);
			addRule(rc, "cbk_choice_filter", v.choiceFilter);
			addRule(rc, "cbk_pii", v.pii);
			t.addCell(rc);
		}
		return t;
	}

	/*
	 * ------------------------------------------------------------------------------------------
	 * Frequencies in the pdf and DDI
	 */
	private CodebookFrequencies.Form frequencyForm(CodebookFrequencies fr, String formName) {
		if(fr == null || formName == null) {
			return null;
		}
		for(CodebookFrequencies.Form ff : fr.forms) {
			if(formName.equals(ff.name)) {
				return ff;
			}
		}
		return null;
	}

	private HashMap<String, CodebookFrequencies.Variable> frequencies(CodebookFrequencies fr, String formName) {
		CodebookFrequencies.Form ff = frequencyForm(fr, formName);
		if(ff == null) {
			return null;
		}
		HashMap<String, CodebookFrequencies.Variable> m = new HashMap<> ();
		for(CodebookFrequencies.Variable fv : ff.variables) {
			m.put(fv.name, fv);
		}
		return m;
	}

	private CodebookFrequencies.Choice frequencyChoice(CodebookFrequencies.Variable fv, String value) {
		if(fv == null || fv.choices == null || value == null) {
			return null;
		}
		for(CodebookFrequencies.Choice fc : fv.choices) {
			if(value.equals(fc.value)) {
				return fc;
			}
		}
		return null;
	}

	/*
	 * The count for a category of an exported column: a choice of a select question, or selected
	 * and not selected for a column that holds one choice of a select multiple.  Null if not known
	 */
	private Long categoryCount(CodebookFrequencies.Variable fv, CodebookExportVariable v, String value) {
		if(fv == null || fv.restricted) {
			return null;
		}
		Long n = null;
		if(v.choiceValue == null) {
			CodebookFrequencies.Choice fc = frequencyChoice(fv, value);
			n = (fc == null) ? null : fc.count;
		} else {
			CodebookFrequencies.Choice fc = frequencyChoice(fv, v.choiceValue);
			if(fc != null && "1".equals(value)) {
				n = fc.count;
			} else if(fc != null && "0".equals(value) && fc.count >= 0 && fv.answered != null && fv.answered >= 0) {
				n = fv.answered - fc.count;
			}
		}
		return (n == null || n < 0) ? null : n;		// Hidden counts are left out
	}

	private void sumStat(XMLStreamWriter w, String ns, String type, Long n) throws Exception {
		if(n != null && n >= 0) {
			sumStat(w, ns, type, String.valueOf(n));
		}
	}

	private void sumStat(XMLStreamWriter w, String ns, String type, Double d) throws Exception {
		if(d != null) {
			sumStat(w, ns, type, String.valueOf(d));
		}
	}

	private void sumStat(XMLStreamWriter w, String ns, String type, String text) throws Exception {
		w.writeStartElement(ns, "sumStat");
		w.writeAttribute("type", type);
		w.writeCharacters(text);
		w.writeEndElement();
	}

	private String frequencyNote(CodebookFrequencies fr) {
		String note = localisation.getString("cbk_freq_scope");
		if(fr.smallHidden) {
			note += " " + localisation.getString("cbk_freq_small");
		}
		if(fr.medianLeftOut) {
			note += " " + localisation.getString("cbk_freq_no_median");
		}
		return note;
	}

	/*
	 * The lines of figures under the values of a question
	 */
	private ArrayList<String> frequencyLines(CodebookFrequencies.Variable fv) {
		ArrayList<String> lines = new ArrayList<> ();
		if(fv.restricted) {
			lines.add(localisation.getString("cbk_freq_restricted"));
			return lines;
		}
		if(fv.other != null && fv.other != 0) {
			lines.add(localisation.getString("cbk_freq_other") + ": " + count(fv.other));
		}
		lines.add(localisation.getString("cbk_freq_answered") + " " + count(fv.answered) + " \u00b7 "
				+ localisation.getString("cbk_freq_missing") + " " + count(fv.missing));
		StringBuilder sb = new StringBuilder();
		addStat(sb, "cbk_freq_min", number(fv.min));
		addStat(sb, "cbk_freq_max", number(fv.max));
		addStat(sb, "cbk_freq_mean", number(fv.mean));
		addStat(sb, "cbk_freq_median", number(fv.median));
		addStat(sb, "cbk_freq_sd", number(fv.sd));
		addStat(sb, "cbk_freq_first", fv.first);
		addStat(sb, "cbk_freq_last", fv.last);
		if(sb.length() > 0) {
			lines.add(sb.toString());
		}
		return lines;
	}

	private void addStat(StringBuilder sb, String key, String value) {
		if(value != null) {
			if(sb.length() > 0) {
				sb.append(" \u00b7 ");
			}
			sb.append(localisation.getString(key)).append(" ").append(value);
		}
	}

	/*
	 * A count, with hidden counts shown as the page shows them
	 */
	private String count(Long n) {
		if(n == null) {
			return "";
		}
		if(n == CodebookFrequencies.FEW) {
			return "<" + CodebookFrequencies.SMALL;
		}
		if(n == CodebookFrequencies.HIDDEN) {
			return localisation.getString("cbk_freq_hidden");
		}
		return NumberFormat.getIntegerInstance(localisation.getLocale()).format(n);
	}

	private String countPercent(long n, Double percent) {
		String text = count(n);
		if(percent != null) {
			text += " (" + number(percent) + "%)";
		}
		return text;
	}

	private String number(Double d) {
		if(d == null) {
			return null;
		}
		NumberFormat nf = NumberFormat.getNumberInstance(localisation.getLocale());
		nf.setMaximumFractionDigits(2);
		return nf.format(d);
	}

	/*
	 * Text outside a table in a borderless single cell, so that right to left text is shaped
	 */
	private PdfPTable textBlock(String text, boolean bold, float size) {
		return textBlock(PdfFonts.getPhrase(text, bold, size), text);
	}

	private PdfPTable textBlock(Phrase ph, String text) {
		PdfPTable t = new PdfPTable(1);
		t.setWidthPercentage(100);
		PdfPCell c = new PdfPCell(ph);
		c.setBorder(Rectangle.NO_BORDER);
		c.setPadding(0);
		c.setPaddingBottom(2);
		setDirection(c, text);
		t.addCell(c);
		return t;
	}

	/*
	 * Labels in a right to left language need a right to left cell, iText only shapes Arabic in one.
	 * Names, types and expressions are left to right so cells that only hold them are not changed.
	 */
	private void setDirection(PdfPCell c, String ... texts) {
		boolean isRtl = false;
		for(String t : texts) {
			if(isRtlText(t)) {
				isRtl = true;
				break;
			}
		}
		if(isRtl) {
			c.setRunDirection(PdfWriter.RUN_DIRECTION_RTL);
		}
	}

	private boolean isRtlText(String text) {
		if(text == null) {
			return false;
		}
		for(int i = 0; i < text.length(); i++) {
			char ch = text.charAt(i);
			if(ch >= 0x0590 && ch <= 0x08FF) {		// Hebrew, Arabic, Syriac, Thaana
				return true;
			}
		}
		return false;
	}

	private PdfPCell cell(String text, boolean bold) {
		PdfPCell c = emptyCell();
		c.addElement(new Paragraph(PdfFonts.getPhrase(text == null ? "" : text, bold, FONT_SIZE)));
		return c;
	}

	/*
	 * A cell for a variable row.  The ascender and descender are used so that text sits at the
	 * top of the cell rather than a full line below it.
	 */
	private PdfPCell emptyCell() {
		PdfPCell c = new PdfPCell();
		c.setBorderColor(BaseColor.LIGHT_GRAY);
		c.setPadding(3);
		c.setPaddingBottom(4);
		c.setUseAscender(true);
		c.setUseDescender(true);
		return c;
	}

	private int bundleSize = 0;		// Surveys in the bundle codebook being written or exported, 0 for a survey's codebook

	/*
	 * In a bundle codebook, the surveys that include a question when not all do, and how it differs in some of them
	 */
	public ArrayList<String> bundleLines(CodebookVariable v) {
		ArrayList<String> lines = new ArrayList<> ();
		if(v.surveys != null && v.surveys.size() < bundleSize) {
			lines.add(localisation.getString("cbk_in_surveys") + ": " + String.join(", ", v.surveys));
		}
		if(v.variants != null) {
			for(CodebookVariant cv : v.variants) {
				StringBuilder sb = new StringBuilder(localisation.getString("cbk_differs")
						.replace("%s1", String.join(", ", cv.surveys))).append(": ");
				boolean first = true;
				for(CodebookDifference d : cv.differences) {
					if(!first) {
						sb.append("; ");
					}
					first = false;
					sb.append(localisation.getString(differenceKey(d.field))).append(" = ")
						.append(d.value == null ? localisation.getString("cbk_not_set") : d.value);
				}
				lines.add(sb.toString());
			}
		}
		return lines;
	}

	/*
	 * The label of a property that can differ between surveys
	 */
	public static String differenceKey(String field) {
		switch(field) {
			case "label": return "cbk_label";
			case "hint": return "cbk_hint";
			case "type": return "cbk_type";
			case "required": return "cbk_required";
			case "relevance": return "cbk_relevance";
			case "constraint": return "cbk_constraint";
			case "constraintMessage": return "cbk_constraint_msg";
			case "calculation": return "cbk_calculation";
			case "defaultValue": return "cbk_default";
			case "readOnly": return "cbk_readonly";
			case "choiceFilter": return "cbk_choice_filter";
			case "choicesSource": return "cbk_choices_from";
			case "pii": return "cbk_pii";
			default: return "cbk_type";
		}
	}

	private Paragraph small(String text) {
		Phrase ph = PdfFonts.getPhrase(text, false, SMALL_SIZE);
		for(Chunk ch : ph.getChunks()) {
			ch.getFont().setColor(MUTED);
		}
		return new Paragraph(ph);
	}

	private void addRule(PdfPCell c, String key, String value) {
		if(value != null) {
			Phrase ph = PdfFonts.getPhrase(localisation.getString(key) + ": ", true, SMALL_SIZE);
			ph.addAll(PdfFonts.getPhrase(value, false, SMALL_SIZE));
			c.addElement(new Paragraph(ph));
		}
	}

	/*
	 * Page footer
	 */
	private class Footer extends PdfPageEventHelper {
		private String text;

		Footer(String text) {
			this.text = text;
		}

		@Override
		public void onEndPage(PdfWriter writer, Document document) {
			String page = localisation.getString("cbk_page").replace("%s1", String.valueOf(writer.getPageNumber()));
			Rectangle r = document.getPageSize();
			ColumnText.showTextAligned(writer.getDirectContent(), Element.ALIGN_LEFT,
					PdfFonts.getPhrase(text, false, SMALL_SIZE), document.left(), r.getBottom() + 24, 0);
			ColumnText.showTextAligned(writer.getDirectContent(), Element.ALIGN_RIGHT,
					PdfFonts.getPhrase(page, false, SMALL_SIZE), document.right(), r.getBottom() + 24, 0);
		}
	}

	/*
	 * ----------------------------------------------------------------------------------------
	 * Standard exports: DDI Codebook 2.5 and Frictionless Data Package
	 * These describe the files written by the csv data export, so variables are named as the
	 * export names its columns.  The columns come from the same function that the export uses.
	 */

	public static final String DDI = "ddi";
	public static final String DATA_PACKAGE = "datapackage";

	/*
	 * Get the codebook and the data files it describes
	 */
	public ArrayList<CodebookExportFile> getExportFiles(Connection sd, Connection cResults, Codebook cb,
			String user, boolean superUser) throws Exception {
		return buildExportFiles(cb, getColumns(sd, cResults, cb, user, superUser));
	}

	/*
	 * The columns of each form that the user can see, as the csv export gets them, by form id
	 */
	public HashMap<Integer, ArrayList<TableColumn>> getColumns(Connection sd, Connection cResults, Codebook cb,
			String user, boolean superUser) throws Exception {

		HashMap<Integer, ArrayList<TableColumn>> columns = new HashMap<> ();
		if(cb.bundle) {
			return getBundleColumns(sd, cResults, cb, user, superUser);
		}
		boolean first = true;
		for(CodebookForm f : cb.forms) {
			ArrayList<TableColumn> cols = GeneralUtilityMethods.getColumnsInForm(
					sd,
					cResults,
					localisation,
					cb.language == null ? "none" : cb.language,
					cb.surveyId,
					cb.surveyIdent,
					user,
					null,				// roles are applied for the user
					f.parentFormId,
					f.formId,
					f.tableName,
					true,				// read only columns, they can be exported
					false,				// parent key, not in the export
					false,				// bad
					false,				// instance id, not in the export
					first,				// the main form has the meta data
					first,
					first,
					first,
					first,
					false,				// survey duration
					first,				// case management
					superUser,
					false,				// hxl
					false,				// audit
					tz,
					false,				// mgmt
					false,				// accuracy and altitude
					true);				// server calculations
			columns.put(f.formId, cols);
			first = false;
		}
		return columns;
	}

	/*
	 * The columns of each form of a bundle codebook: those of the form in each survey, each column once, in the order
	 * of the first survey that has it
	 */
	private HashMap<Integer, ArrayList<TableColumn>> getBundleColumns(Connection sd, Connection cResults, Codebook cb,
			String user, boolean superUser) throws Exception {

		HashMap<Integer, ArrayList<TableColumn>> columns = new HashMap<> ();
		boolean first = true;
		for(CodebookForm f : cb.forms) {
			ArrayList<TableColumn> merged = new ArrayList<> ();
			ArrayList<String> names = new ArrayList<> ();
			for(CodebookFormSource src : f.sources) {
				ArrayList<TableColumn> cols = GeneralUtilityMethods.getColumnsInForm(
						sd, cResults, localisation,
						cb.language == null ? "none" : cb.language,
						src.sId, src.sIdent, user,
						null,				// roles are applied for the user
						src.parentFormId, src.formId, f.tableName,
						true, false, false, false,
						first, first, first, first, first,
						false,
						first,
						superUser, false, false, tz, false, false, true);
				for(TableColumn tc : cols) {
					if(!names.contains(tc.column_name)) {
						names.add(tc.column_name);
						merged.add(tc);
					}
				}
			}
			columns.put(f.formId, merged);
			first = false;
		}
		return columns;
	}

	/*
	 * Describe each column of the exported files, using the questions in the codebook
	 */
	public ArrayList<CodebookExportFile> buildExportFiles(Codebook cb, HashMap<Integer, ArrayList<TableColumn>> columns) {

		ArrayList<CodebookExportFile> files = new ArrayList<> ();
		bundleSize = cb.bundle && cb.bundleSurveys != null ? cb.bundleSurveys.size() : 0;
		for(CodebookForm f : cb.forms) {
			CodebookExportFile ef = new CodebookExportFile();
			ef.formName = f.name;
			ef.fileName = (f.tableName == null ? f.name : f.tableName) + ".csv";
			ef.parentForm = f.parentForm;
			ef.repeatLabel = f.repeatLabel;
			files.add(ef);

			/*
			 * The questions in the order they appear, preloads first in the main form
			 */
			ArrayList<CodebookVariable> ordered = new ArrayList<> ();
			if(f.parentForm == null) {
				for(CodebookVariable v : cb.meta) {
					if(v.columnName != null) {		// instanceID and instanceName are server columns
						ordered.add(v);
					}
				}
			}
			ordered.addAll(f.variables);
			HashMap<String, CodebookVariable> questions = new HashMap<> ();
			for(CodebookVariable v : ordered) {
				questions.put(v.name, v);
			}

			/*
			 * Group the export's columns by the question they hold data for
			 */
			ArrayList<TableColumn> cols = columns.get(f.formId);
			HashMap<String, ArrayList<TableColumn>> byQuestion = new HashMap<> ();
			if(cols != null) {
				for(TableColumn tc : cols) {
					CodebookVariable q = (tc.question_name == null) ? null : questions.get(tc.question_name);
					if(q == null) {
						ef.variables.add(systemVariable(tc));		// Server columns come first, as in the export
					} else {
						byQuestion.computeIfAbsent(q.name, k -> new ArrayList<> ()).add(tc);
					}
				}
			}

			/*
			 * Each question, with the columns the export has for it.  A question that has
			 * no data yet has no column, so name it as the export will
			 */
			for(CodebookVariable q : ordered) {
				ArrayList<TableColumn> qCols = byQuestion.get(q.name);
				if(qCols != null) {
					for(TableColumn tc : qCols) {
						String smapType = tc.type == null ? "" : tc.type;
						if(smapType.equals("geopoint")) {
							// The csv export splits a point into latitude and longitude
							ef.variables.add(coordinate(q, "lat", "cbk_lat"));
							ef.variables.add(coordinate(q, "lon", "cbk_lon"));
						} else if(smapType.equals("select") && !tc.compressed && tc.column_name.contains("__")) {
							ef.variables.add(choiceColumn(q, tc));
						} else {
							ef.variables.add(questionVariable(q, tc.column_name));
						}
					}
				} else if(q.columnName != null) {
					if("geopoint".equals(q.type)) {
						ef.variables.add(coordinate(q, "lat", "cbk_lat"));
						ef.variables.add(coordinate(q, "lon", "cbk_lon"));
					} else if("select_multiple".equals(q.type) && !q.compressed && q.choices != null && !q.choices.isEmpty()) {
						for(CodebookChoice c : q.choices) {
							TableColumn tc = new TableColumn();
							tc.column_name = q.columnName + "__" + c.columnName;
							tc.option_name = c.label;
							ef.variables.add(choiceColumn(q, tc));
						}
					} else {
						ef.variables.add(questionVariable(q, q.columnName));
					}
				}
			}
		}
		return files;
	}

	private CodebookExportVariable questionVariable(CodebookVariable q, String name) {
		CodebookExportVariable v = new CodebookExportVariable();
		v.name = name;
		v.questionName = q.name;
		v.label = (q.label != null) ? q.label : q.name;
		v.questionText = q.hidden ? null : q.label;
		v.hint = q.hint;
		v.type = q.type;
		v.dataType = getDataType(q.type);
		v.format = q.format;
		v.universe = q.relevance;
		v.derivation = q.calculation;
		v.pii = q.pii;
		v.required = "yes".equals(q.required) && q.relevance == null;
		v.notes = q.constraint == null ? null
				: localisation.getString("cbk_constraint") + ": " + q.constraint
					+ (q.constraintMessage == null ? "" : " (" + q.constraintMessage + ")");
		for(String line : bundleLines(q)) {		// Bundle codebook: the surveys that include it and how it differs
			v.notes = (v.notes == null ? "" : v.notes + ". ") + line;
		}

		if(q.choices != null) {
			v.categories = q.choices;
			// Only a select one with a list in the survey is limited to these values
			v.closedCategories = "select_one".equals(q.type) && !q.choices.isEmpty();
		}
		if("select_multiple".equals(q.type) || "rank".equals(q.type)) {
			v.format = localisation.getString("cbk_f_space_separated");
		}
		return v;
	}

	/*
	 * A column for one choice of a select multiple question that is not compressed
	 */
	private CodebookExportVariable choiceColumn(CodebookVariable q, TableColumn tc) {
		String value = tc.column_name.substring(tc.column_name.lastIndexOf("__") + 2);
		String choiceLabel = tc.option_name;
		String choiceValue = value;
		if(q.choices != null) {
			for(CodebookChoice c : q.choices) {
				if(value.equals(c.value) || value.equals(c.columnName)) {
					choiceLabel = c.label;
					choiceValue = c.value;
				}
			}
		}
		CodebookExportVariable v = questionVariable(q, tc.column_name);
		v.choiceValue = choiceValue;
		v.label = v.label + " - " + (choiceLabel == null ? value : choiceLabel);
		v.dataType = "integer";
		v.format = localisation.getString("cbk_f_choice_column");
		v.categories = new ArrayList<> ();
		v.categories.add(new CodebookChoice("0", localisation.getString("cbk_not_selected")));
		v.categories.add(new CodebookChoice("1", localisation.getString("cbk_selected")));
		v.closedCategories = true;
		v.required = false;
		return v;
	}

	private CodebookExportVariable coordinate(CodebookVariable q, String name, String key) {
		CodebookExportVariable v = questionVariable(q, name);
		v.label = v.label + " (" + localisation.getString(key) + ")";
		v.dataType = "number";
		v.format = localisation.getString(key);
		return v;
	}

	/*
	 * A column added by the server, such as the time of upload
	 */
	private CodebookExportVariable systemVariable(TableColumn tc) {
		CodebookExportVariable v = new CodebookExportVariable();
		v.name = tc.column_name;
		v.label = (tc.humanName != null && tc.humanName.trim().length() > 0) ? tc.humanName
				: (tc.displayName != null ? tc.displayName : tc.column_name);
		v.type = (tc.type == null || tc.type.length() == 0) ? "text" : tc.type;
		v.dataType = getDataType(v.type);
		v.format = getFormat(v.type);
		v.notes = localisation.getString("cbk_system_column");
		return v;
	}

	/*
	 * The type of a value as a Frictionless Table Schema type
	 */
	private String getDataType(String type) {
		if(type == null) {
			return "string";
		}
		switch(type) {
			case "integer":
			case "int": return "integer";
			case "decimal":
			case "range": return "number";
			case "date":
			case "today": return "date";
			case "dateTime":
			case "start":
			case "end": return "datetime";
			case "time": return "time";
			case "boolean": return "boolean";
			default: return "string";
		}
	}

	/*
	 * DDI Codebook 2.5
	 * Element order follows the schema, which requires it
	 */
	public void writeDdi(Codebook cb, ArrayList<CodebookExportFile> files, OutputStream os) throws Exception {
		writeDdi(cb, files, null, os);
	}

	/*
	 * With frequencies as summary and category statistics when fr is not null
	 */
	public void writeDdi(Codebook cb, ArrayList<CodebookExportFile> files, CodebookFrequencies fr, OutputStream os) throws Exception {

		final String NS = "ddi:codebook:2_5";
		ByteArrayOutputStream raw = new ByteArrayOutputStream();
		XMLStreamWriter w = XMLOutputFactory.newInstance().createXMLStreamWriter(raw, "UTF-8");
		w.writeStartDocument("UTF-8", "1.0");
		w.setDefaultNamespace(NS);
		w.writeStartElement(NS, "codeBook");
		w.writeDefaultNamespace(NS);
		w.writeNamespace("xsi", "http://www.w3.org/2001/XMLSchema-instance");
		w.writeAttribute("http://www.w3.org/2001/XMLSchema-instance", "schemaLocation",
				"ddi:codebook:2_5 http://www.ddialliance.org/Specification/DDI-Codebook/2.5/XMLSchema/codebook.xsd");
		w.writeAttribute("version", "2.5");

		// Document description
		w.writeStartElement(NS, "docDscr");
		w.writeStartElement(NS, "citation");
		w.writeStartElement(NS, "titlStmt");
		element(w, NS, "titl", localisation.getString("cbk_title") + ": " + cb.surveyName);
		w.writeEndElement();
		w.writeStartElement(NS, "prodStmt");
		w.writeStartElement(NS, "prodDate");
		if(cb.generatedIso != null) {
			w.writeAttribute("date", cb.generatedIso);
		}
		w.writeCharacters(cb.generated == null ? "" : cb.generated);
		w.writeEndElement();
		element(w, NS, "software", "Smap");
		w.writeEndElement();
		w.writeEndElement();	// citation
		w.writeEndElement();	// docDscr

		// Study description
		w.writeStartElement(NS, "stdyDscr");
		w.writeStartElement(NS, "citation");
		w.writeStartElement(NS, "titlStmt");
		element(w, NS, "titl", cb.surveyName);
		element(w, NS, "IDNo", cb.surveyIdent);
		w.writeEndElement();
		w.writeStartElement(NS, "verStmt");
		element(w, NS, "version", String.valueOf(cb.version));
		w.writeEndElement();
		w.writeEndElement();	// citation
		w.writeStartElement(NS, "dataAccs");
		w.writeStartElement(NS, "notes");
		w.writeCharacters(localisation.getString("cbk_missing"));
		w.writeEndElement();
		if(fr != null) {
			element(w, NS, "notes", frequencyNote(fr));
		}
		w.writeEndElement();	// dataAccs
		w.writeEndElement();	// stdyDscr

		// Files
		int fileIdx = 0;
		for(CodebookExportFile f : files) {
			fileIdx++;
			w.writeStartElement(NS, "fileDscr");
			w.writeAttribute("ID", "F" + fileIdx);
			w.writeStartElement(NS, "fileTxt");
			element(w, NS, "fileName", f.fileName);
			element(w, NS, "fileCont", fileContent(f));
			w.writeStartElement(NS, "dimensns");
			CodebookFrequencies.Form ff = frequencyForm(fr, f.formName);
			if(ff != null && ff.rows >= 0) {
				element(w, NS, "caseQnty", String.valueOf(ff.rows));
			}
			element(w, NS, "varQnty", String.valueOf(f.variables.size()));
			w.writeEndElement();
			element(w, NS, "fileType", "text/csv");
			w.writeEndElement();	// fileTxt
			w.writeEndElement();	// fileDscr
		}

		// Variables
		w.writeStartElement(NS, "dataDscr");
		fileIdx = 0;
		int varIdx = 0;
		for(CodebookExportFile f : files) {
			fileIdx++;
			HashMap<String, CodebookFrequencies.Variable> freq = frequencies(fr, f.formName);
			for(CodebookExportVariable v : f.variables) {
				varIdx++;
				CodebookFrequencies.Variable fv = (freq == null || v.questionName == null) ? null : freq.get(v.questionName);
				w.writeStartElement(NS, "var");
				w.writeAttribute("ID", "V" + varIdx);
				w.writeAttribute("name", v.name);
				w.writeAttribute("files", "F" + fileIdx);
				if(v.categories != null || "string".equals(v.dataType)) {
					w.writeAttribute("intrvl", "discrete");
				} else if("integer".equals(v.dataType) || "number".equals(v.dataType)) {
					w.writeAttribute("intrvl", "contin");
				}
				element(w, NS, "labl", v.label);
				if(v.pii != null) {
					element(w, NS, "security", localisation.getString("cbk_pii") + ": " + v.pii);
				}
				if(v.questionText != null || v.hint != null) {
					w.writeStartElement(NS, "qstn");
					if(v.questionText != null) {
						element(w, NS, "qstnLit", v.questionText);
					}
					if(v.hint != null) {
						element(w, NS, "ivuInstr", v.hint);
					}
					w.writeEndElement();
				}
				if(v.universe != null) {
					element(w, NS, "universe", v.universe);
				}
				if(fv != null && !fv.restricted) {
					sumStat(w, NS, "vald", fv.answered);
					sumStat(w, NS, "invd", fv.missing);
					if(v.choiceValue == null && !v.name.equals("lat") && !v.name.equals("lon")) {
						sumStat(w, NS, "min", fv.min);
						sumStat(w, NS, "max", fv.max);
						sumStat(w, NS, "mean", fv.mean);
						sumStat(w, NS, "medn", fv.median);
						sumStat(w, NS, "stdev", fv.sd);
					}
				}
				if(v.format != null) {
					element(w, NS, "txt", v.format);
				}
				if(v.categories != null) {
					for(CodebookChoice c : v.categories) {
						w.writeStartElement(NS, "catgry");
						element(w, NS, "catValu", c.value);
						if(c.label != null) {
							element(w, NS, "labl", c.label);
						}
						Long freqCount = categoryCount(fv, v, c.value);
						if(freqCount != null) {
							w.writeStartElement(NS, "catStat");
							w.writeAttribute("type", "freq");
							w.writeCharacters(String.valueOf(freqCount));
							w.writeEndElement();
						}
						w.writeEndElement();
					}
				}
				if(v.derivation != null) {
					w.writeStartElement(NS, "derivation");
					element(w, NS, "drvcmd", v.derivation);
					w.writeEndElement();
				}
				w.writeStartElement(NS, "varFormat");
				w.writeAttribute("type", ("integer".equals(v.dataType) || "number".equals(v.dataType)) ? "numeric" : "character");
				w.writeAttribute("schema", "other");
				w.writeAttribute("formatname", v.type == null ? v.dataType : v.type);
				w.writeEndElement();
				if(v.notes != null) {
					element(w, NS, "notes", v.notes);
				}
				w.writeEndElement();	// var
			}
		}
		w.writeEndElement();	// dataDscr

		w.writeEndElement();	// codeBook
		w.writeEndDocument();
		w.flush();
		w.close();

		// Indent so that people can read it
		TransformerFactory tf = TransformerFactory.newInstance();
		tf.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
		tf.setAttribute(XMLConstants.ACCESS_EXTERNAL_STYLESHEET, "");
		Transformer t = tf.newTransformer();
		t.setOutputProperty(OutputKeys.INDENT, "yes");
		t.setOutputProperty(OutputKeys.ENCODING, "UTF-8");
		t.setOutputProperty("{http://xml.apache.org/xslt}indent-amount", "2");
		t.transform(new StreamSource(new ByteArrayInputStream(raw.toByteArray())), new StreamResult(os));
	}

	private void element(XMLStreamWriter w, String ns, String name, String text) throws Exception {
		w.writeStartElement(ns, name);
		w.writeCharacters(text == null ? "" : text);
		w.writeEndElement();
	}

	private String fileContent(CodebookExportFile f) {
		if(f.parentForm == null) {
			return localisation.getString("cbk_form") + ": " + f.formName;
		}
		return localisation.getString("cbk_repeat") + ": " + (f.repeatLabel != null ? f.repeatLabel : f.formName)
				+ ". " + localisation.getString("cbk_repeat_file").replace("%s1", f.parentForm);
	}

	/*
	 * Frictionless Data Package with a table schema for each file
	 */
	public void writeDataPackage(Codebook cb, ArrayList<CodebookExportFile> files, OutputStream os) throws Exception {

		LinkedHashMap<String, Object> pkg = new LinkedHashMap<> ();
		pkg.put("name", packageName(cb.surveyIdent));
		pkg.put("title", cb.surveyName);
		pkg.put("version", String.valueOf(cb.version));
		if(cb.generatedIso != null) {
			pkg.put("created", cb.generatedIso);
		}
		pkg.put("description", localisation.getString("cbk_missing"));

		ArrayList<Object> resources = new ArrayList<> ();
		for(CodebookExportFile f : files) {
			LinkedHashMap<String, Object> r = new LinkedHashMap<> ();
			r.put("name", packageName(f.fileName.replace(".csv", "")));
			r.put("path", f.fileName);
			r.put("title", fileContent(f));
			r.put("format", "csv");
			r.put("mediatype", "text/csv");

			LinkedHashMap<String, Object> schema = new LinkedHashMap<> ();
			ArrayList<Object> fields = new ArrayList<> ();
			for(CodebookExportVariable v : f.variables) {
				LinkedHashMap<String, Object> fd = new LinkedHashMap<> ();
				fd.put("name", v.name);
				fd.put("title", v.label);
				StringBuilder desc = new StringBuilder();
				appendDesc(desc, v.questionText);
				appendDesc(desc, v.hint);
				appendDesc(desc, v.format);
				if(v.universe != null) {
					appendDesc(desc, localisation.getString("cbk_relevance") + ": " + v.universe);
				}
				if(v.derivation != null) {
					appendDesc(desc, localisation.getString("cbk_calculation") + ": " + v.derivation);
				}
				appendDesc(desc, v.notes);
				if(v.pii != null) {
					appendDesc(desc, localisation.getString("cbk_pii") + ": " + v.pii);
				}
				if(desc.length() > 0) {
					fd.put("description", desc.toString());
				}
				fd.put("type", v.dataType);
				if("datetime".equals(v.dataType) || "date".equals(v.dataType) || "time".equals(v.dataType)) {
					fd.put("format", "any");
				}
				LinkedHashMap<String, Object> constraints = new LinkedHashMap<> ();
				if(v.required) {
					constraints.put("required", true);
				}
				if(v.categories != null && v.closedCategories) {
					ArrayList<Object> values = new ArrayList<> ();
					for(CodebookChoice c : v.categories) {
						values.add("integer".equals(v.dataType) ? (Object) Integer.valueOf(c.value) : c.value);
					}
					constraints.put("enum", values);
				}
				if(!constraints.isEmpty()) {
					fd.put("constraints", constraints);
				}
				if(v.categories != null && !v.categories.isEmpty()) {
					ArrayList<Object> cats = new ArrayList<> ();
					for(CodebookChoice c : v.categories) {
						LinkedHashMap<String, Object> cat = new LinkedHashMap<> ();
						cat.put("value", "integer".equals(v.dataType) ? (Object) Integer.valueOf(c.value) : c.value);
						cat.put("label", c.label == null ? "" : c.label);
						cats.add(cat);
					}
					fd.put("categories", cats);
				}
				fields.add(fd);
			}
			schema.put("fields", fields);
			ArrayList<String> missing = new ArrayList<> ();
			missing.add("");
			schema.put("missingValues", missing);
			r.put("schema", schema);
			resources.add(r);
		}
		pkg.put("resources", resources);

		Gson gson = new GsonBuilder().setPrettyPrinting().disableHtmlEscaping().create();
		OutputStreamWriter out = new OutputStreamWriter(os, StandardCharsets.UTF_8);
		out.write(gson.toJson(pkg));
		out.flush();
	}

	private void appendDesc(StringBuilder sb, String text) {
		if(text != null && text.trim().length() > 0) {
			if(sb.length() > 0) {
				sb.append("\n");
			}
			sb.append(text);
		}
	}

	/*
	 * Package and resource names are lower case letters, numbers and . - _
	 */
	private String packageName(String in) {
		String n = (in == null ? "codebook" : in).toLowerCase().replaceAll("[^a-z0-9._-]", "_");
		return n.length() == 0 ? "codebook" : n;
	}
}
