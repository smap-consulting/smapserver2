import java.io.*;
import java.util.*;

import org.smap.sdal.managers.CodebookFrequencyManager;
import org.smap.sdal.managers.CodebookManager;
import org.smap.sdal.model.*;

import com.itextpdf.text.pdf.PdfReader;
import com.itextpdf.text.pdf.parser.PdfTextExtractor;

/*
 * Tests for the codebook that do not need a database.  Run them with run.sh in this directory
 * after a build of sdDAL.
 *
 * A survey is made in memory with groups, a repeat, a note, selects with listed, missing and
 * external choices, a calculation, a server calculation, a preload, markup in labels and two
 * languages, one of them Arabic.  The codebook model, pdf, DDI and Data Package are checked.
 */
public class CodebookTests {

	static int failures = 0;

	public static void main(String[] args) throws Exception {
		File dir = new File(args.length > 0 ? args[0] : "target/codebook-tests");
		dir.mkdirs();

		ResourceBundle loc = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", new Locale("en"));
		CodebookManager cm = new CodebookManager(loc, "UTC");
		Survey s = makeSurvey();

		System.out.println("Model");
		Codebook cb = cm.build(s, "English", "tester", "2026-12-02 10:00 UTC");
		model(cb);

		System.out.println("Language");
		languages(cm, s);

		System.out.println("Pdf");
		pdf(cm, cb, dir);

		System.out.println("Exports");
		exports(cm, cb, dir);

		System.out.println("Frequencies");
		frequencies(cb);
		hiding();

		System.out.println(failures == 0 ? "PASS" : "FAIL " + failures);
		System.exit(failures == 0 ? 0 : 1);
	}

	static void model(Codebook cb) {
		check("survey name", "Household", cb.surveyName);
		check("language", "English", cb.language);
		check("languages", "[English, Arabic]", cb.languages.toString());
		check("forms", 2, cb.forms.size());
		check("meta", 3, cb.meta.size());
		check("meta name", "start", cb.meta.get(0).name);
		check("meta format", "Date and time the form was opened", cb.meta.get(0).format);
		check("meta hidden", true, cb.meta.get(0).hidden);
		check("meta label same as type dropped", null, cb.meta.get(0).label);
		check("instance id", "instanceID", cb.meta.get(1).name);
		check("instance id format", "Unique identifier of the submission", cb.meta.get(1).format);
		check("instance name", "instanceName", cb.meta.get(2).name);
		check("instance name calculation", "concat(${name})", cb.meta.get(2).calculation);

		CodebookForm main = cb.forms.get(0);
		check("main names", "[name, age, gender, crops, animals, village, bmi, loc, total]", names(main));

		CodebookVariable name = find(main, "name");
		check("markup removed", "Name of head", name.label);
		check("script text kept as text", "Use <script> as written", name.hint);
		check("group", "Household / Head", name.group);
		check("type text", "text", name.type);
		check("format text", "Text", name.format);
		check("shown", false, name.hidden);
		check("required yes", "yes", name.required);

		CodebookVariable age = find(main, "age");
		check("integer", "integer", age.type);
		check("format integer", "Whole number", age.format);
		check("relevance", "${name} != ''", age.relevance);
		check("constraint", ". < 120", age.constraint);
		check("constraint msg", "Too old", age.constraintMessage);
		check("required expression", "${name} != ''", age.required);
		check("group popped", "Household", age.group);

		CodebookVariable gender = find(main, "gender");
		check("select one", "select_one", gender.type);
		check("list", "gender", gender.listName);
		check("choices", 2, gender.choices.size());
		check("choice", "f", gender.choices.get(1).value);
		check("choice label", "Female", gender.choices.get(1).label);

		CodebookVariable crops = find(main, "crops");
		check("select multiple", "select_multiple", crops.type);
		check("empty list", 0, crops.choices.size());

		CodebookVariable animals = find(main, "animals");
		check("search source", "search('animals')", animals.choicesSource);
		check("search no choices", null, animals.choices);

		CodebookVariable village = find(main, "village");
		check("external source", "villages", village.choicesSource);

		CodebookVariable bmi = find(main, "bmi");
		check("calculate", "calculate", bmi.type);
		check("calculate hidden", true, bmi.hidden);
		check("calculate format", "Calculated in the form", bmi.format);
		check("calculation", "${age} * 2", bmi.calculation);
		check("no group", null, bmi.group);

		CodebookVariable total = find(main, "total");
		check("server calc", "server_calculate", total.type);
		check("server calc hidden", true, total.hidden);
		check("server calc conditions", "${age} > 60 → old; ${age} <= 60 → young", total.calculation);

		CodebookForm members = cb.forms.get(1);
		check("repeat names", "[member_name]", names(members));
		check("repeat parent", "main", members.parentForm);
		check("repeat name", "members", members.repeatName);
		check("repeat label", "Members", members.repeatLabel);
		check("repeat count", "${count}", members.repeatCount);

		check("numbers", 13, cb.variableCount);
		check("first form number", 4, main.variables.get(0).number);
		check("repeat number", 13, members.variables.get(0).number);
	}

	static void languages(CodebookManager cm, Survey s) {
		Codebook ar = cm.build(s, "Arabic", "tester", "now");
		check("arabic", "Arabic", ar.language);
		check("rtl", true, ar.rtl);
		check("arabic label", "الجنس", find(ar.forms.get(0), "gender").label);
		Codebook def = cm.build(s, "Klingon", "tester", "now");
		check("fallback to default", "English", def.language);
		Codebook none = cm.build(s, null, "tester", "now");
		check("null language", "English", none.language);
	}

	static void pdf(CodebookManager cm, Codebook cb, File dir) throws Exception {
		File f = new File(dir, "codebook.pdf");
		try (OutputStream os = new FileOutputStream(f)) {
			cm.writePdf(cb, os, false);
		}
		PdfReader r = new PdfReader(f.getAbsolutePath());
		StringBuilder sb = new StringBuilder();
		for(int i = 1; i <= r.getNumberOfPages(); i++) {
			sb.append(PdfTextExtractor.getTextFromPage(r, i)).append('\n');
		}
		String text = sb.toString();
		checkTrue("pdf title", text.contains("Codebook"));
		checkTrue("pdf variable", text.contains("member_name"));
		checkTrue("pdf choice", text.contains("f = Female"));
		checkTrue("pdf format", text.contains("Whole number"));
		checkTrue("pdf hidden", text.contains("Not shown to the user"));
		checkTrue("pdf instance id", text.contains("instanceID"));
		checkTrue("pdf repeat", text.contains("Repeat"));
		checkTrue("pdf outline", r.getCatalog().get(com.itextpdf.text.pdf.PdfName.OUTLINES) != null);
		r.close();

		Codebook ar = cm.build(makeSurvey(), "Arabic", "tester", "now");
		File fa = new File(dir, "codebook_ar.pdf");
		try (OutputStream os = new FileOutputStream(fa)) {
			cm.writePdf(ar, os, true);
		}
		checkTrue("arabic pdf written", fa.length() > 1000);
		System.out.println("  written " + f + " and " + fa);
	}

	static void exports(CodebookManager cm, Codebook cb, File dir) throws Exception {

		// The columns that the csv export would write for each form
		HashMap<Integer, ArrayList<TableColumn>> cols = new HashMap<> ();
		ArrayList<TableColumn> mainCols = new ArrayList<> ();
		mainCols.add(col("prikey", null, "int", "prikey"));
		TableColumn user = col("_user", null, "string", "_user");
		user.humanName = "User";
		mainCols.add(user);
		mainCols.add(col("_start", "start", "dateTime", "_start"));
		mainCols.add(col("name", "name", "string", "name"));
		mainCols.add(col("age", "age", "int", "age"));
		mainCols.add(col("gender", "gender", "select1", "gender"));
		TableColumn a = col("crops__a", "crops", "select", "crops - Apple");
		a.option_name = "Apple";
		mainCols.add(a);
		TableColumn b = col("crops__b", "crops", "select", "crops - Banana");
		b.option_name = "Banana";
		mainCols.add(b);
		mainCols.add(col("loc", "loc", "geopoint", "loc"));
		mainCols.add(col("total", "total", "server_calculate", "total"));
		cols.put(10, mainCols);
		ArrayList<TableColumn> memberCols = new ArrayList<> ();
		memberCols.add(col("member_name", "member_name", "string", "member_name"));
		cols.put(11, memberCols);

		ArrayList<CodebookExportFile> files = cm.buildExportFiles(cb, cols);
		check("export files", 2, files.size());
		check("file name", "s1_main.csv", files.get(0).fileName);
		check("repeat file name", "s1_members.csv", files.get(1).fileName);
		ArrayList<String> names = new ArrayList<> ();
		for(CodebookExportVariable v : files.get(0).variables) {
			names.add(v.name);
		}
		check("export names", "[prikey, _user, _start, name, age, gender, crops__a, crops__b, animals, village, bmi, lat, lon, total]", names.toString());

		CodebookExportVariable prikey = files.get(0).variables.get(0);
		check("system column", "Added by the server", prikey.notes);
		check("system label", "User", files.get(0).variables.get(1).label);
		check("preload described", "Date and time the form was opened", files.get(0).variables.get(2).format);
		check("required", true, files.get(0).variables.get(3).required);
		check("integer", "integer", files.get(0).variables.get(4).dataType);
		CodebookExportVariable gender = files.get(0).variables.get(5);
		check("closed categories", true, gender.closedCategories);
		check("gender categories", 2, gender.categories.size());
		CodebookExportVariable apple = files.get(0).variables.get(6);
		check("choice column label", "Crops - Apple", apple.label);
		check("choice column type", "integer", apple.dataType);
		check("choice column values", "1", apple.categories.get(1).value);
		CodebookExportVariable lat = files.get(0).variables.get(11);
		check("latitude label", "Location (Latitude)", lat.label);
		check("latitude type", "number", lat.dataType);
		check("server calculation", "${age} > 60 → old; ${age} <= 60 → young", files.get(0).variables.get(13).derivation);

		// A survey with no data yet has no columns, they are named as the export will name them
		ArrayList<CodebookExportFile> empty = cm.buildExportFiles(cb, new HashMap<> ());
		ArrayList<String> predicted = new ArrayList<> ();
		for(CodebookExportVariable v : empty.get(0).variables) {
			predicted.add(v.name);
		}
		check("predicted names", "[_start, name, age, gender, crops, animals, village, bmi, lat, lon, total]", predicted.toString());
		check("predicted repeat", 1, empty.get(1).variables.size());

		/*
		 * DDI, valid against the DDI Codebook 2.5 schema
		 */
		File ddi = new File(dir, "codebook_ddi.xml");
		try (OutputStream os = new FileOutputStream(ddi)) {
			cm.writeDdi(cb, files, os);
		}
		String xml = new String(java.nio.file.Files.readAllBytes(ddi.toPath()), "UTF-8");
		checkTrue("ddi var", xml.contains("name=\"crops__a\""));
		checkTrue("ddi category", xml.contains("<catValu>f</catValu>"));
		checkTrue("ddi universe", xml.contains("<universe>${name} != ''</universe>"));
		checkTrue("ddi escaped", xml.contains("Use &lt;script&gt; as written"));
		validDdi("ddi valid against the 2.5 schema", ddi);

		frequencyOutputs(cm, cb, files, dir);

		/*
		 * Frictionless Data Package
		 */
		File dp = new File(dir, "codebook_datapackage.json");
		try (OutputStream os = new FileOutputStream(dp)) {
			cm.writeDataPackage(cb, files, os);
		}
		com.google.gson.JsonObject pkg = com.google.gson.JsonParser.parseString(
				new String(java.nio.file.Files.readAllBytes(dp.toPath()), "UTF-8")).getAsJsonObject();
		check("package name", "s1_1", pkg.get("name").getAsString());
		com.google.gson.JsonArray res = pkg.getAsJsonArray("resources");
		check("resources", 2, res.size());
		check("resource path", "s1_main.csv", res.get(0).getAsJsonObject().get("path").getAsString());
		com.google.gson.JsonObject schemaJ = res.get(0).getAsJsonObject().getAsJsonObject("schema");
		check("missing values", "[\"\"]", schemaJ.get("missingValues").toString());
		com.google.gson.JsonArray fields = schemaJ.getAsJsonArray("fields");
		check("fields", 14, fields.size());
		check("required constraint", "true", fields.get(3).getAsJsonObject().getAsJsonObject("constraints").get("required").toString());
		check("enum", "[\"m\",\"f\"]", fields.get(5).getAsJsonObject().getAsJsonObject("constraints").get("enum").toString());
		check("choice enum", "[0,1]", fields.get(6).getAsJsonObject().getAsJsonObject("constraints").get("enum").toString());
		check("datetime", "datetime", fields.get(2).getAsJsonObject().get("type").getAsString());
		System.out.println("  written " + ddi + " and " + dp);
	}

	static TableColumn col(String column, String question, String type, String display) {
		TableColumn c = new TableColumn();
		c.column_name = column;
		c.question_name = question;
		c.type = type;
		c.displayName = display;
		return c;
	}

	/*
	 * ------------------------------------------------------------------------------------
	 */
	static Survey makeSurvey() throws Exception {
		Survey s = new Survey();
		s.surveyData.id = 1;
		s.surveyData.displayName = "Household";
		s.surveyData.ident = "s1_1";
		s.surveyData.version = 3;
		s.surveyData.projectName = "Test";
		s.surveyData.def_lang = "English";
		s.surveyData.instanceNameDefn = "concat(${name})";
		s.surveyData.languages.add(new Language(1, "English", "en", false));
		s.surveyData.languages.add(new Language(2, "Arabic", "ar", true));
		Language deleted = new Language(3, "Old", "xx", false);
		deleted.deleted = true;
		s.surveyData.languages.add(deleted);

		s.surveyData.meta.add(new MetaItem(-1, "dateTime", "start", "start", "_start", "timestamp", true, "start", null));

		OptionList gender = new OptionList();
		gender.options.add(option("m", "Male", "ذكر"));
		gender.options.add(option("f", "Female", "أنثى"));
		s.surveyData.optionLists.put("gender", gender);
		s.surveyData.optionLists.put("crops", new OptionList());

		Form main = new Form();
		main.id = 10;
		main.tableName = "s1_main";
		main.name = "main";
		main.parentform = 0;
		s.surveyData.forms.add(main);

		main.questions.add(q("begin group", "hh", "Household", null));
		main.questions.add(q("begin group", "head", "Head", null));
		Question name = q("string", "name", "<b>Name</b> of head", "اسم");
		name.labels.get(0).hint = "Use &lt;script&gt; as written";
		name.required = true;
		main.questions.add(name);
		main.questions.add(q("end group", "head_groupEnd", null, null));
		main.questions.add(q("note", "intro", "Read this", null));
		Question age = q("int", "age", "Age", "العمر");
		age.relevant = "${name} != ''";
		age.constraint = ". < 120";
		age.labels.get(0).constraint_msg = "Too old";
		age.required = true;
		age.required_expression = "${name} != ''";
		main.questions.add(age);
		Question g = q("select1", "gender", "Gender", "الجنس");
		g.list_name = "gender";
		main.questions.add(g);
		Question crops = q("select", "crops", "Crops", null);
		crops.list_name = "crops";
		main.questions.add(crops);
		Question animals = q("select1", "animals", "Animals", null);
		animals.list_name = "animals";
		animals.appearance = "minimal search('animals')";
		main.questions.add(animals);
		Question village = q("select1", "village", "Village", null);
		village.list_name = "villages";
		village.external_choices = true;
		village.external_table = "villages";
		main.questions.add(village);
		main.questions.add(q("end group", "hh_groupEnd", null, null));
		Question bmi = q("string", "bmi", null, null);
		bmi.visible = false;
		bmi.calculation = "${age} * 2";
		main.questions.add(bmi);
		main.questions.add(q("geopoint", "loc", "Location", null));
		Question rep = q("begin repeat", "members", "Members", null);
		rep.id = 99;
		rep.source = null;
		rep.calculation = "${count}";
		main.questions.add(rep);
		Question total = q("server_calculate", "total", null, null);
		total.source = null;
		total.server_calculation = new ServerCalculation();
		total.server_calculation.addCondition(new Condition("${age} > 60", "old"));
		total.server_calculation.addCondition(new Condition("${age} <= 60", "young"));
		main.questions.add(total);
		Question instanceName = q("string", "instanceName", null, null);
		main.questions.add(instanceName);
		Question deletedQ = q("string", "gone", "Gone", null);
		deletedQ.soft_deleted = true;
		main.questions.add(deletedQ);

		Form members = new Form();
		members.id = 11;
		members.tableName = "s1_members";
		members.name = "members";
		members.parentform = 10;
		members.parentQuestion = 99;
		members.questions.add(q("string", "member_name", "Member name", null));
		s.surveyData.forms.add(members);

		return s;
	}

	static Question q(String type, String name, String en, String ar) {
		Question q = new Question();
		q.type = type;
		q.name = name;
		q.columnName = name.toLowerCase();
		q.source = "user";
		q.visible = true;
		Label l1 = new Label();
		l1.text = en;
		Label l2 = new Label();
		l2.text = ar;
		q.labels.add(l1);
		q.labels.add(l2);
		q.labels.add(new Label());
		return q;
	}

	static Option option(String value, String en, String ar) {
		Option o = new Option();
		o.value = value;
		Label l1 = new Label();
		l1.text = en;
		Label l2 = new Label();
		l2.text = ar;
		o.labels.add(l1);
		o.labels.add(l2);
		return o;
	}

	static CodebookVariable find(CodebookForm f, String name) {
		for(CodebookVariable v : f.variables) {
			if(v.name.equals(name)) {
				return v;
			}
		}
		throw new RuntimeException("Variable not found: " + name);
	}

	static String names(CodebookForm f) {
		ArrayList<String> n = new ArrayList<> ();
		for(CodebookVariable v : f.variables) {
			n.add(v.name);
		}
		return n.toString();
	}

	/*
	 * The query for a form: what is counted, the parameters, and the rows that are in scope
	 */
	static void frequencies(Codebook cb) {
		CodebookForm main = cb.forms.get(0);
		CodebookForm members = cb.forms.get(1);
		HashMap<Integer, CodebookForm> byId = new HashMap<> ();
		for(CodebookForm f : cb.forms) {
			byId.put(f.formId, f);
		}
		String where = " where true and district = ?";
		check("main scope", " from s1_main where true and district = ?",
				CodebookFrequencyManager.scope(main, main, byId, where));
		check("repeat scope", " from s1_members where s1_members._bad = 'false' and s1_members.parkey in "
				+ "(select prikey from s1_main where true and district = ?)",
				CodebookFrequencyManager.scope(members, main, byId, where));

		// Village is in the table but the role does not show it
		ArrayList<TableColumn> visible = new ArrayList<> ();
		visible.add(col("_start", "start", "dateTime", "_start"));
		visible.add(col("name", "name", "string", "name"));
		visible.add(col("age", "age", "int", "age"));
		visible.add(col("gender", "gender", "select1", "gender"));
		visible.add(col("crops__a", "crops", "select", "crops - Apple"));
		visible.add(col("crops__b", "crops", "select", "crops - Banana"));
		visible.add(col("loc", "loc", "geopoint", "loc"));
		HashMap<String, String> table = new HashMap<> ();
		table.put("_upload_time", "timestamp with time zone");
		table.put("_start", "timestamp with time zone");
		table.put("name", "text");
		table.put("age", "integer");
		table.put("gender", "text");
		table.put("crops__a", "integer");
		table.put("crops__b", "integer");
		table.put("village", "text");
		table.put("loc", "USER-DEFINED");

		ArrayList<CodebookVariable> vars = new ArrayList<> ();
		vars.addAll(cb.meta);
		vars.addAll(main.variables);
		CodebookFrequencyManager.FormQuery fq = CodebookFrequencyManager.buildQuery(main, true,
				CodebookFrequencyManager.scope(main, main, byId, where), vars, visible, table, "Australia/Brisbane");
		String sql = fq.sql;
		checkTrue("rows counted", sql.startsWith("select count(*) as c0, "));
		checkTrue("latest upload", sql.contains("to_char(max(_upload_time) at time zone ?"));
		checkTrue("start as first and last", sql.contains("to_char(min(_start) at time zone ?"));
		checkTrue("text answered only", sql.contains("count(nullif(name, ''))") && !sql.contains("min(cast(name"));
		checkTrue("non text counted without conversion", sql.contains("count(age)") && sql.contains("count(_start)"));
		checkTrue("number statistics", sql.contains("avg(cast(age as double precision))")
				&& sql.contains("stddev_samp(cast(age as double precision))"));
		checkTrue("median not in the main query", !sql.contains("percentile_cont"));
		check("median query", "select percentile_cont(0.5) within group (order by cast(age as double precision)) as m0"
				+ " from s1_main where true and district = ?", fq.medianSql());
		checkTrue("select one choice bound", sql.contains("count(*) filter (where cast(gender as text) = ?)"));
		checkTrue("select multiple columns", sql.contains("count(*) filter (where cast(crops__a as text) = '1')")
				&& sql.contains("count(*) filter (where cast(crops__a as text) = '1' or cast(crops__b as text) = '1')"));
		checkTrue("geopoint counted", sql.contains("count(loc)"));
		checkTrue("hidden column not read", !sql.contains("village"));
		checkTrue("scope last", sql.endsWith(" from s1_main where true and district = ?"));
		check("params", "[Australia/Brisbane, Australia/Brisbane, Australia/Brisbane, m, f]", fq.params.toString());
		checkTrue("no values in the sql", !sql.contains("'m'") && !sql.contains("'f'"));
	}

	/*
	 * Counts from 1 to 4 hidden, and the counts they could be worked out from
	 */
	static void hiding() {
		CodebookFrequencies fr = new CodebookFrequencies();
		fr.records = 20;
		CodebookFrequencies.Form f = new CodebookFrequencies.Form();
		f.rows = 20;
		fr.forms.add(f);

		CodebookFrequencies.Variable few = variable("few", 3, 17);
		few.mean = 4.0;
		few.first = "2026-01-01";
		CodebookFrequencies.Variable many = variable("many", 18, 2);
		many.mean = 4.0;
		CodebookFrequencies.Variable one = variable("one", 20, 0);
		one.choices = new ArrayList<> ();
		one.choices.add(choice("a", 12));
		one.choices.add(choice("b", 6));
		one.choices.add(choice("c", 2));
		one.other = 0L;
		CodebookFrequencies.Variable other = variable("other", 20, 0);
		other.choices = new ArrayList<> ();
		other.choices.add(choice("a", 14));
		other.choices.add(choice("b", 3));
		other.other = 3L;
		CodebookFrequencies.Variable multi = variable("multi", 20, 0);
		multi.choices = new ArrayList<> ();
		multi.choices.add(choice("a", 20));
		multi.choices.add(choice("b", 1));
		f.variables.add(few);
		f.variables.add(many);
		f.variables.add(one);
		f.variables.add(other);
		f.variables.add(multi);

		CodebookFrequencyManager.hideSmall(fr);
		long FEW = CodebookFrequencies.FEW;
		check("records shown", 20L, fr.records);
		check("few answered hidden", FEW, (long) few.answered);
		check("few missing hidden as it gives answered away", CodebookFrequencies.HIDDEN, (long) few.missing);
		check("few statistics hidden", null, few.mean);
		check("few dates hidden", null, few.first);
		check("small missing shown", 2L, (long) many.missing);
		check("statistics shown", 4.0, many.mean);
		check("small choice hidden", FEW, one.choices.get(2).count);
		check("small choice percent hidden", null, one.choices.get(2).percent);
		check("next smallest hidden too, not as a small count", CodebookFrequencies.HIDDEN, one.choices.get(1).count);
		check("largest shown", 12L, one.choices.get(0).count);
		check("two hidden need no more", 14L, other.choices.get(0).count);
		check("small other hidden", FEW, (long) other.other);
		check("select multiple hides only the small", 20L, multi.choices.get(0).count);
		check("select multiple small hidden", FEW, multi.choices.get(1).count);

		CodebookFrequencies.Variable fewChoices = variable("fewChoices", 3, 17);
		fewChoices.choices = new ArrayList<> ();
		fewChoices.choices.add(choice("a", 2));
		fewChoices.choices.add(choice("b", 1));
		fewChoices.other = 0L;
		CodebookFrequencies fr2 = new CodebookFrequencies();
		CodebookFrequencies.Form f2 = new CodebookFrequencies.Form();
		f2.rows = 20;
		f2.variables.add(fewChoices);
		fr2.forms.add(f2);
		CodebookFrequencyManager.hideSmall(fr2);
		check("choices of a few answered hidden", FEW + "," + FEW, fewChoices.choices.get(0).count + "," + fewChoices.choices.get(1).count);
		check("missing of a few answered hidden", CodebookFrequencies.HIDDEN, (long) fewChoices.missing);

		CodebookFrequencies tiny = new CodebookFrequencies();
		tiny.records = 2;
		tiny.latest = "2026-12-03 10:00";
		CodebookFrequencyManager.hideSmall(tiny);
		check("few records hidden", FEW, tiny.records);
		check("latest of a few records hidden", null, tiny.latest);
	}

	static CodebookFrequencies.Variable variable(String name, long answered, long missing) {
		CodebookFrequencies.Variable v = new CodebookFrequencies.Variable();
		v.name = name;
		v.answered = answered;
		v.missing = missing;
		return v;
	}

	static CodebookFrequencies.Choice choice(String value, long count) {
		CodebookFrequencies.Choice c = new CodebookFrequencies.Choice();
		c.value = value;
		c.count = count;
		c.percent = 50.0;
		return c;
	}

	/*
	 * Validate a DDI file against the DDI Codebook 2.5 schema
	 */
	static void validDdi(String what, File ddi) {
		try {
			javax.xml.validation.SchemaFactory sf = javax.xml.validation.SchemaFactory.newInstance(javax.xml.XMLConstants.W3C_XML_SCHEMA_NS_URI);
			// Kept outside the Eclipse projects, whose validator would check each schema module on its own
			File schemaDir = new File("../tests/ddi-2.5");
			// The schema imports xml.xsd from the w3c, use the local copy
			sf.setResourceResolver((type, ns, publicId, systemId, baseURI) -> {
				if(systemId != null && systemId.startsWith("http") && systemId.endsWith("xml.xsd")) {
					try {
						org.w3c.dom.ls.DOMImplementationLS ls = (org.w3c.dom.ls.DOMImplementationLS)
								org.w3c.dom.bootstrap.DOMImplementationRegistry.newInstance().getDOMImplementation("LS");
						org.w3c.dom.ls.LSInput in = ls.createLSInput();
						in.setByteStream(new FileInputStream(new File(schemaDir, "xml.xsd")));
						in.setSystemId(new File(schemaDir, "xml.xsd").toURI().toString());
						return in;
					} catch (Exception e) {
						throw new RuntimeException(e);
					}
				}
				return null;
			});
			javax.xml.validation.Schema schema = sf.newSchema(new File(schemaDir, "codebook.xsd"));
			schema.newValidator().validate(new javax.xml.transform.stream.StreamSource(ddi));
			check(what, true, true);
		} catch (Exception e) {
			check(what, "valid", e.getMessage());
		}
	}

	/*
	 * The pdf and DDI with frequencies
	 */
	static void frequencyOutputs(CodebookManager cm, Codebook cb, ArrayList<CodebookExportFile> files, File dir) throws Exception {
		CodebookFrequencies fr = new CodebookFrequencies();
		fr.records = 20;
		fr.latest = "2026-12-03 10:00";
		fr.smallHidden = true;
		CodebookFrequencies.Form main = new CodebookFrequencies.Form();
		main.name = cb.forms.get(0).name;
		main.rows = 20;
		fr.forms.add(main);
		CodebookFrequencies.Variable name = variable("name", 0, 0);
		name.answered = null;
		name.missing = null;
		name.restricted = true;
		main.variables.add(name);
		CodebookFrequencies.Variable age = variable("age", 18, 2);
		age.min = 20.0;
		age.max = 70.0;
		age.mean = 41.5;
		age.median = 40.0;
		age.sd = 12.3;
		main.variables.add(age);
		CodebookFrequencies.Variable gender = variable("gender", 18, 2);
		gender.choices = new ArrayList<> ();
		gender.choices.add(choice("m", 10));
		gender.choices.get(0).percent = 55.56;
		gender.choices.add(choice("f", 8));
		gender.choices.get(1).percent = 44.44;
		gender.other = 0L;
		main.variables.add(gender);
		CodebookFrequencies.Variable crops = variable("crops", 15, 5);
		crops.choices = new ArrayList<> ();
		crops.choices.add(choice("a", 12));
		crops.choices.add(choice("b", CodebookFrequencies.FEW));
		crops.choices.get(1).percent = null;
		main.variables.add(crops);
		CodebookFrequencies.Form members = new CodebookFrequencies.Form();
		members.name = cb.forms.get(1).name;
		members.rows = 30;
		members.variables.add(variable("member_name", 29, 1));
		fr.forms.add(members);

		File f = new File(dir, "codebook_freq.pdf");
		try (OutputStream os = new FileOutputStream(f)) {
			cm.writePdf(cb, fr, os, false);
		}
		PdfReader r = new PdfReader(f.getAbsolutePath());
		StringBuilder sb = new StringBuilder();
		for(int i = 1; i <= r.getNumberOfPages(); i++) {
			sb.append(PdfTextExtractor.getTextFromPage(r, i)).append('\n');
		}
		r.close();
		String text = sb.toString();
		checkTrue("pdf records", text.contains("Records 20"));
		checkTrue("pdf latest", text.contains("Latest upload 2026-12-03 10:00"));
		checkTrue("pdf note", text.contains("Frequencies count the records you can see"));
		checkTrue("pdf choice count", text.contains("m = Male 10 (55.56%)") || text.contains("m = Male   10 (55.56%)"));
		checkTrue("pdf answered", text.contains("Answered 18 \u00b7 Missing 2"));
		checkTrue("pdf statistics", text.contains("Mean 41.5") && text.contains("SD 12.3"));
		checkTrue("pdf small count", text.contains("<5"));
		checkTrue("pdf restricted", text.contains("Not shown for your role"));
		checkTrue("pdf repeat rows", text.contains("Repeat rows: 30"));
		checkTrue("pdf without frequencies has none", !pdfText(cm, cb, dir).contains("Answered"));

		File ddi = new File(dir, "codebook_freq_ddi.xml");
		try (OutputStream os = new FileOutputStream(ddi)) {
			cm.writeDdi(cb, files, fr, os);
		}
		String xml = new String(java.nio.file.Files.readAllBytes(ddi.toPath()), "UTF-8");
		checkTrue("ddi cases", xml.contains("<caseQnty>20</caseQnty>") && xml.contains("<caseQnty>30</caseQnty>"));
		checkTrue("ddi valid and missing", xml.contains("<sumStat type=\"vald\">18</sumStat>") && xml.contains("<sumStat type=\"invd\">2</sumStat>"));
		checkTrue("ddi statistics", xml.contains("<sumStat type=\"mean\">41.5</sumStat>") && xml.contains("<sumStat type=\"medn\">40.0</sumStat>"));
		checkTrue("ddi category frequency", xml.contains("<catStat type=\"freq\">10</catStat>"));
		checkTrue("ddi choice column selected", xml.contains("<catStat type=\"freq\">12</catStat>") && xml.contains("<catStat type=\"freq\">3</catStat>"));
		checkTrue("ddi hidden count left out", !xml.contains(">-1<") && !xml.contains(">-2<"));
		checkTrue("ddi note", xml.contains("Frequencies count the records you can see"));
		validDdi("ddi with frequencies valid against the 2.5 schema", ddi);
	}

	static String pdfText(CodebookManager cm, Codebook cb, File dir) throws Exception {
		File f = new File(dir, "codebook_plain.pdf");
		try (OutputStream os = new FileOutputStream(f)) {
			cm.writePdf(cb, os, false);
		}
		PdfReader r = new PdfReader(f.getAbsolutePath());
		StringBuilder sb = new StringBuilder();
		for(int i = 1; i <= r.getNumberOfPages(); i++) {
			sb.append(PdfTextExtractor.getTextFromPage(r, i)).append('\n');
		}
		r.close();
		return sb.toString();
	}

	static void check(String what, Object expected, Object actual) {
		if(Objects.equals(expected, actual)) {
			System.out.println("  ok   " + what);
		} else {
			failures++;
			System.out.println("  FAIL " + what + ": expected [" + expected + "] got [" + actual + "]");
		}
	}

	static void checkTrue(String what, boolean v) {
		check(what, true, v);
	}
}
