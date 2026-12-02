import java.io.*;
import java.util.*;

import org.apache.poi.ss.usermodel.*;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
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
 * languages, one of them Arabic.  The codebook model, pdf and xlsx are checked.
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

		System.out.println("Xlsx");
		xlsx(cm, cb, dir);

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
		check("main names", "[name, age, gender, crops, animals, village, bmi, total]", names(main));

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

		check("numbers", 12, cb.variableCount);
		check("first form number", 4, main.variables.get(0).number);
		check("repeat number", 12, members.variables.get(0).number);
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

	static void xlsx(CodebookManager cm, Codebook cb, File dir) throws Exception {
		File f = new File(dir, "codebook.xlsx");
		try (OutputStream os = new FileOutputStream(f)) {
			cm.writeXlsx(cb, os);
		}
		try (Workbook wb = new XSSFWorkbook(new FileInputStream(f))) {
			check("sheets", "survey,variables,choices",
					wb.getSheetName(0) + "," + wb.getSheetName(1) + "," + wb.getSheetName(2));
			Sheet v = wb.getSheet("variables");
			check("variable rows", 13, v.getPhysicalNumberOfRows());
			check("format header", "format", v.getRow(0).getCell(6).getStringCellValue());
			check("hidden value", "yes", v.getRow(1).getCell(7).getStringCellValue());
			check("header", "name", v.getRow(0).getCell(3).getStringCellValue());
			check("meta form", "meta", v.getRow(1).getCell(1).getStringCellValue());
			check("last row form", "members", v.getRow(12).getCell(1).getStringCellValue());
			Sheet c = wb.getSheet("choices");
			check("choice rows", 3, c.getPhysicalNumberOfRows());
			check("choice value", "m", c.getRow(1).getCell(1).getStringCellValue());
		}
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
