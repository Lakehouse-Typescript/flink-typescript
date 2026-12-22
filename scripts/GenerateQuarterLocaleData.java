import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;

public class GenerateQuarterLocaleData {
  private static String quote(String value) {
    StringBuilder result = new StringBuilder("\"");
    for (char c : value.toCharArray()) {
      if (c == '"' || c == '\\') result.append('\\').append(c);
      else if (c < 32) result.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
      else result.append(c);
    }
    return result.append('"').toString();
  }

  public static void main(String[] args) {
    System.setOut(new java.io.PrintStream(System.out, true, StandardCharsets.UTF_8));
    Map<List<String>, TreeSet<String>> groups = new LinkedHashMap<>();
    Locale[] locales = Locale.getAvailableLocales();
    Arrays.sort(locales, (a, b) -> a.toLanguageTag().compareTo(b.toLanguageTag()));
    for (Locale locale : locales) {
      if (locale.getLanguage().isEmpty()) continue;
      List<String> names = new ArrayList<>();
      for (String pattern : List.of("QQQ", "QQQQ", "QQQQQ", "qqq", "qqqq", "qqqqq")) {
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern(pattern, locale);
        for (int month : new int[]{1, 4, 7, 10}) {
          names.add(formatter.format(LocalDate.of(2024, month, 1)));
        }
      }
      groups.computeIfAbsent(names, ignored -> new TreeSet<>()).add(locale.toLanguageTag());
    }
    System.out.println("// Generated with Java 21 by scripts/GenerateQuarterLocaleData.java.");
    System.out.println("// Unicode license in docs/unicode-license.txt.");
    System.out.println("export const quarterLocaleData: readonly (readonly [string, string])[] = [");
    groups.forEach((names, groupLocales) -> {
      System.out.println("\t[" + quote(String.join(" ", groupLocales)) + ", " + quote(String.join("\u001f", names)) + "],");
    });
    System.out.println("];");
  }
}
