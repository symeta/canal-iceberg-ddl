package poc.ddl;

import java.io.Serializable;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

/** 解析 ddl-policy.yaml。未知的键或值直接报错。 */
public class DdlPolicy implements Serializable {
  public static final String IGNORE = "ignore";
  public static final String IGNORE_ALERT = "ignore_and_alert";
  public static final String PAUSE = "pause_and_alert";
  public static final String APPLY = "apply";
  public static final String VERSIONED = "add_versioned_column";

  private static final String RESUME = "resume_token";
  /** 每个键允许的值，第一个是默认值。 */
  private static final Map<String, List<String>> ALLOWED = new LinkedHashMap<>();

  static {
    ALLOWED.put("drop_table", Arrays.asList(IGNORE_ALERT, IGNORE, PAUSE));
    ALLOWED.put("truncate_table", Arrays.asList(IGNORE_ALERT, IGNORE, PAUSE));
    ALLOWED.put("rename_table", Arrays.asList(PAUSE, IGNORE_ALERT));
    ALLOWED.put("recreate_table", Arrays.asList(PAUSE, IGNORE_ALERT));
    ALLOWED.put("add_column", Arrays.asList(APPLY, IGNORE_ALERT));
    ALLOWED.put("widen_type", Arrays.asList(APPLY, VERSIONED));
    ALLOWED.put("incompatible_type", Arrays.asList(VERSIONED, PAUSE));
    ALLOWED.put("drop_column", Arrays.asList("keep_null"));
    ALLOWED.put("rename_column", Arrays.asList("add_new_keep_old"));
  }

  private final HashMap<String, String> defaults = new HashMap<>();
  private final HashMap<String, HashMap<String, String>> tables = new HashMap<>();

  @SuppressWarnings("unchecked")
  public static DdlPolicy parse(String yaml) {
    Object root = new Yaml(new SafeConstructor(new LoaderOptions())).load(yaml);
    if (!(root instanceof Map)) {
      throw new IllegalArgumentException("DDL 策略文件为空或格式不对");
    }
    DdlPolicy p = new DdlPolicy();
    ALLOWED.forEach((k, v) -> p.defaults.put(k, v.get(0)));
    for (Map.Entry<String, Object> e : ((Map<String, Object>) root).entrySet()) {
      if (e.getKey().equals("default")) {
        p.defaults.putAll(check("default", (Map<String, Object>) e.getValue()));
      } else if (e.getKey().equals("tables")) {
        if (e.getValue() != null) {
          ((Map<String, Object>) e.getValue()).forEach(
              (t, v) -> p.tables.put(t.toLowerCase(Locale.ROOT), check(t, (Map<String, Object>) v)));
        }
      } else {
        throw new IllegalArgumentException("DDL 策略：未知的顶层键 " + e.getKey());
      }
    }
    return p;
  }

  private static HashMap<String, String> check(String where, Map<String, Object> in) {
    HashMap<String, String> out = new HashMap<>();
    if (in != null) {
      in.forEach((k, raw) -> {
        String v = String.valueOf(raw);
        if (!(k.equals(RESUME) && !where.equals("default"))) {
          List<String> ok = ALLOWED.get(k);
          if (ok == null) {
            throw new IllegalArgumentException("DDL 策略 " + where + "：未知的键 " + k);
          }
          if (!ok.contains(v)) {
            throw new IllegalArgumentException("DDL 策略 " + where + "." + k + "：不支持 " + v + "，可选 " + ok);
          }
        }
        out.put(k, v);
      });
    }
    return out;
  }

  public String action(String table, String key) {
    HashMap<String, String> t = tables.get(table);
    return t != null && t.containsKey(key) ? t.get(key) : defaults.get(key);
  }

  public String resumeToken(String table) {
    HashMap<String, String> t = tables.get(table);
    return t == null ? "" : t.getOrDefault(RESUME, "");
  }
}
