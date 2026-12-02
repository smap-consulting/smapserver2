package org.smap.sdal.managers;

import java.io.OutputStream;
import java.sql.Connection;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.ResourceBundle;
import java.util.TimeZone;
import java.util.logging.Logger;

import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.CellStyle;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.ss.util.CellRangeAddress;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.HtmlSanitise;
import org.smap.sdal.Utilities.PdfFonts;
import org.smap.sdal.model.Codebook;
import org.smap.sdal.model.CodebookChoice;
import org.smap.sdal.model.CodebookForm;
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
import org.smap.sdal.model.Survey;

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

		SimpleDateFormat df = new SimpleDateFormat("yyyy-MM-dd HH:mm z");
		df.setTimeZone(TimeZone.getTimeZone(tz));
		return build(survey, language, user, df.format(new Date()));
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
				choices.add(new CodebookChoice(o.value, text));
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
		PdfPTable title = textBlock(localisation.getString("cbk_title") + ": " + cb.surveyName, true, 16);
		title.setSpacingAfter(8);
		document.add(title);

		PdfPTable study = new PdfPTable(new float[] {1, 3});
		study.setWidthPercentage(60);
		study.setHorizontalAlignment(Element.ALIGN_LEFT);
		addStudyRow(study, "cbk_survey", cb.surveyName);
		addStudyRow(study, "cbk_ident", cb.surveyIdent);
		addStudyRow(study, "cbk_version", String.valueOf(cb.version));
		addStudyRow(study, "cbk_project", cb.project);
		addStudyRow(study, "cbk_language", cb.language);
		addStudyRow(study, "cbk_languages", String.join(", ", cb.languages));
		addStudyRow(study, "cbk_count", String.valueOf(cb.variableCount));
		addStudyRow(study, "cbk_generated", cb.generated);
		addStudyRow(study, "cbk_by", cb.generatedBy);
		document.add(study);

		Paragraph missing = new Paragraph(PdfFonts.getPhrase(localisation.getString("cbk_missing"), false, FONT_SIZE));
		missing.setSpacingBefore(6);
		missing.setSpacingAfter(10);
		document.add(missing);

		/*
		 * Variables
		 */
		PdfOutline root = writer.getRootOutline();
		int dest = 0;
		if(cb.meta.size() > 0) {
			String heading = localisation.getString("cbk_meta");
			addHeading(document, writer, root, heading, "cbk" + dest++);
			document.add(getVariableTable(cb.meta, landscape));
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
			if(f.variables.size() > 0) {
				document.add(getVariableTable(f.variables, landscape));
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

	private PdfPTable getVariableTable(ArrayList<CodebookVariable> variables, boolean landscape) throws Exception {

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
			setDirection(qc, v.label, v.hint);
			t.addCell(qc);

			// Values
			PdfPCell valc = emptyCell();
			if(v.choices != null) {
				if(v.choices.isEmpty()) {
					valc.addElement(small(localisation.getString("cbk_no_choices")));
				}
				for(CodebookChoice c : v.choices) {
					valc.addElement(new Paragraph(PdfFonts.getPhrase(c.value + " = " + (c.label == null ? "" : c.label), false, SMALL_SIZE)));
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
	 * XLSX data dictionary
	 * Column names are fixed, not translated, so that the file can be read by programs
	 */

	private static final String [] VAR_COLS = {"number", "form", "group", "name", "type", "list_name", "format", "hidden", "label", "hint",
			"required", "relevant", "constraint", "constraint_message", "calculation", "default", "read_only",
			"choice_filter", "appearance", "parameters", "pii", "choices_source"};

	public void writeXlsx(Codebook cb, OutputStream os) throws Exception {

		try (Workbook wb = new XSSFWorkbook()) {
			CellStyle header = wb.createCellStyle();
			org.apache.poi.ss.usermodel.Font bold = wb.createFont();
			bold.setBold(true);
			header.setFont(bold);

			/*
			 * Survey details
			 */
			Sheet survey = wb.createSheet("survey");
			int r = 0;
			r = kv(survey, r, header, "survey", cb.surveyName);
			r = kv(survey, r, header, "ident", cb.surveyIdent);
			r = kv(survey, r, header, "version", String.valueOf(cb.version));
			r = kv(survey, r, header, "project", cb.project);
			r = kv(survey, r, header, "language", cb.language);
			r = kv(survey, r, header, "languages", String.join(", ", cb.languages));
			r = kv(survey, r, header, "variables", String.valueOf(cb.variableCount));
			r = kv(survey, r, header, "generated", cb.generated);
			r = kv(survey, r, header, "generated_by", cb.generatedBy);
			r = kv(survey, r, header, "missing_values", localisation.getString("cbk_missing"));
			survey.setColumnWidth(0, 18 * 256);
			survey.setColumnWidth(1, 80 * 256);

			/*
			 * Variables
			 */
			Sheet vars = wb.createSheet("variables");
			r = 0;
			Row h = vars.createRow(r++);
			for(int i = 0; i < VAR_COLS.length; i++) {
				Cell c = h.createCell(i);
				c.setCellValue(VAR_COLS[i]);
				c.setCellStyle(header);
			}
			for(CodebookVariable v : cb.meta) {
				r = addVariableRow(vars, r, "meta", v);
			}
			for(CodebookForm f : cb.forms) {
				for(CodebookVariable v : f.variables) {
					r = addVariableRow(vars, r, f.name, v);
				}
			}
			vars.createFreezePane(0, 1);
			vars.setAutoFilter(new CellRangeAddress(0, Math.max(0, r - 1), 0, VAR_COLS.length - 1));

			/*
			 * Choices, once for each list
			 */
			Sheet choices = wb.createSheet("choices");
			r = 0;
			h = choices.createRow(r++);
			String [] cCols = {"list_name", "value", "label", "order"};
			for(int i = 0; i < cCols.length; i++) {
				Cell c = h.createCell(i);
				c.setCellValue(cCols[i]);
				c.setCellStyle(header);
			}
			HashSet<String> done = new HashSet<> ();
			for(CodebookForm f : cb.forms) {
				for(CodebookVariable v : f.variables) {
					if(v.choices != null && v.listName != null && !done.contains(v.listName)) {
						done.add(v.listName);
						int order = 1;
						for(CodebookChoice ch : v.choices) {
							Row row = choices.createRow(r++);
							row.createCell(0).setCellValue(v.listName);
							row.createCell(1).setCellValue(ch.value == null ? "" : ch.value);
							row.createCell(2).setCellValue(ch.label == null ? "" : ch.label);
							row.createCell(3).setCellValue(order++);
						}
					}
				}
			}
			choices.createFreezePane(0, 1);

			wb.write(os);
		}
	}

	private int kv(Sheet sheet, int r, CellStyle header, String key, String value) {
		Row row = sheet.createRow(r);
		Cell k = row.createCell(0);
		k.setCellValue(key);
		k.setCellStyle(header);
		row.createCell(1).setCellValue(value == null ? "" : value);
		return r + 1;
	}

	private int addVariableRow(Sheet sheet, int r, String form, CodebookVariable v) {
		Row row = sheet.createRow(r);
		String [] values = {null, form, v.group, v.name, v.type, v.listName, v.format, v.hidden ? "yes" : "no", v.label, v.hint,
				v.required, v.relevance, v.constraint, v.constraintMessage, v.calculation, v.defaultValue, v.readOnly,
				v.choiceFilter, v.appearance, v.parameters, v.pii, v.choicesSource};
		row.createCell(0).setCellValue(v.number);
		for(int i = 1; i < values.length; i++) {
			row.createCell(i).setCellValue(values[i] == null ? "" : values[i]);
		}
		return r + 1;
	}
}
