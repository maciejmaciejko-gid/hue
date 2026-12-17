ace.define("ace/mode/flink_highlight_rules",["require","exports","module","ace/lib/oop","ace/mode/text_highlight_rules"], function (require, exports, module) {
  "use strict";

  var oop = require("../lib/oop");
  var TextHighlightRules = require("./text_highlight_rules").TextHighlightRules;

  var FlinkHighlightRules = function () {

    var keywords = (
        "ABSENT|ADD|ADMIN|AFTER|ALL|ALTER|ANALYZE|AND|ANY|ARCHIVE|AS|ASC|ASYMMETRIC|AUTHORIZATION|BEFORE|BEGIN|BETWEEN|BOTH|BUCKET|BUCKETS|BY|CACHE|CALL|CASCADE|CASE|CAST|CATALOG|CATALOGS|CHANGE|CHANGELOG_MODE|CLUSTER|CLUSTERED|CLUSTERSTATUS|COLLECTION|COLUMN|COLUMNS|COMMENT|COMMIT|COMPACT|COMPACTIONS|COMPILE|COMPUTE|CONCATENATE|CONDITIONAL|CONF|CONSTRAINT|CONSTRAINTS|CONTINUE|CONTINUOUS|CREATE|CROSS|CUBE|CUMULATE|CURRENT|CURRENT_DATE|CURRENT_TIMESTAMP|CURSOR|DATA|DATABASE|DATABASES|DATETIME|DAY|DAYOFWEEK|DAYS|DBPROPERTIES|DEFAULT|DEFERRED|DEFINE|DEFINED|DELETE|DEPENDENCY|DESC|DESCRIBE|DESCRIPTOR|DIRECTORIES|DIRECTORY|DISABLE|DISTINCT|DISTRIBUTE|DISTRIBUTED|DISTRIBUTION|DRAIN|DROP|ELEM_TYPE|ELSE|EMPTY|ENABLE|END|ENFORCED|ERROR|ESCAPE|ESCAPED|ESTIMATED_COST|EXCEPT|EXCHANGE|EXCLUDING|EXCLUSIVE|EXECUTE|EXISTS|EXPLAIN|EXPORT|EXTENDED|EXTERNAL|EXTRACT|FETCH|FIELDS|FILE|FILEFORMAT|FILTER|FINAL|FIRST|FLOOR|FOLLOWING|FOR|FOREIGN|FORMAT|FORMATTED|FRESHNESS|FROM|FULL|FUNCTION|FUNCTIONS|GENERATED|GRANT|GROUP|GROUPING|HASH|HAVING|HOLD_DDLTIME|HOP|HOUR|HOURS|IDXPROPERTIES|IF|IGNORE|ILIKE|IMPORT|IN|INCLUDING|INDEX|INDEXES|INNER|INPATH|INPUT|INPUTDRIVER|INPUTFORMAT|INSERT|INTERSECT|INTERVAL|INTO|IS|ITEMS|JAR|JARS|JAVA|JOB|JOBS|JOIN|JSON|JSON_EXECUTION_PLAN|KEY|KEYS|KEY_TYPE|LANGUAGE|LAST|LATERAL|LEADING|LEFT|LESS|LIKE|LIMIT|LINES|LOAD|LOCAL|LOCATION|LOCK|LOCKS|LOGICAL|LONG|MACRO|MAPJOIN|MATCH|MATCH_RECOGNIZE|MATERIALIZED|MEASURES|METADATA|MINUS|MINUTE|MINUTES|MODEL|MODELS|MODIFY|MODULES|MONTH|MONTHS|MORE|MSCK|NATURAL|NEXT|NONE|NOSCAN|NOT|NOVALIDATE|NO_DROP|NULLS|OBJECT|OF|OFFLINE|OFFSET|ON|ONE|ONLY|OPTION|OPTIONS|OR|ORDER|ORDINALITY|OUT|OUTER|OUTPUT|OUTPUTDRIVER|OUTPUTFORMAT|OVER|OVERLAPS|OVERWRITE|OVERWRITING|OWNER|PARTIALSCAN|PARTITION|PARTITIONED|PARTITIONS|PAST|PATTERN|PER|PERCENT|PLACING|PLAN|PLAN_ADVICE|PLUS|PRECEDING|PRECISION|PRESERVE|PRETTY|PRIMARY|PRINCIPALS|PROCEDURE|PROCEDURES|PROTECTION|PURGE|PYTHON|QUALIFY|QUARTER|QUARTERS|RANGE|READ|READONLY|READS|REBUILD|RECORDREADER|RECORDWRITER|REDUCE|REFERENCES|REFRESH|REFRESH_MODE|REGEXP|RELOAD|RENAME|REPAIR|REPLACE|RESET|RESTRICT|RESUME|RETURNING|REVOKE|REWRITE|RIGHT|RLIKE|ROLE|ROLES|ROLLBACK|ROLLUP|ROW|ROWS|RUNNING|SAVEPOINT|SCALA|SCHEMA|SCHEMAS|SECOND|SECONDS|SELECT|SEMI|SERDEPROPERTIES|SERVER|SESSION|SET|SETS|SHARED|SHOW|SHOW_DATABASE|SIMILAR|SKEWED|SKIP|SOME|SORT|SORTED|SQL|SSL|START|STATEMENT|STATISTICS|STOP|STORED|STREAMTABLE|SUBSET|SUSPEND|SYMMETRIC|SYNC|SYSTEM|SYSTEM_TIME|TABLE|TABLES|TABLESAMPLE|TBLPROPERTIES|TEMPORARY|TERMINATED|THEN|TO|TOUCH|TRAILING|TRANSACTIONAL|TRANSACTIONS|TRANSFORM|TRIGGER|TRUNCATE|TUMBLE|UESCAPE|UNARCHIVE|UNBOUNDED|UNCONDITIONAL|UNDO|UNION|UNIQUEJOIN|UNLOCK|UNNEST|UNSET|UNSIGNED|UPDATE|URI|USE|USER|USING|UTC|UTCTIMESTAMP|UTC_TIMESTAMP|VALUE|VALUES|VALUE_TYPE|VARYING|VIEW|VIEWS|VIRTUAL|WATERMARK|WATERMARKS|WEEK|WEEKS|WHEN|WHERE|WHILE|WINDOW|WITH|WITHIN|WITHOUT|WRAPPER|YEAR|YEARS|ZONE"
    );

    var builtinConstants = (
        "FALSE|NULL|TRUE|UNKNOWN"
    );

    var builtinFunctions = (
        "ABS|ACOS|ADD_MONTHS|AES_DECRYPT|AES_ENCRYPT|ARRAY|ARRAY_AGG|ARRAY_APPEND|ARRAY_CONCAT|ARRAY_CONTAINS|ARRAY_DISTINCT|ARRAY_EXCEPT|ARRAY_INTERSECT|ARRAY_JOIN|ARRAY_MAX|ARRAY_MIN|ARRAY_POSITION|ARRAY_PREPEND|ARRAY_REMOVE|ARRAY_REVERSE|ARRAY_SLICE|ARRAY_SORT|ARRAY_UNION|ASCII|ASIN|ATAN|ATAN2|AVG|BASE64|BIN|BINARY|BROUND|BTRIM|CARDINALITY|CAST|CBRT|CEIL|CEILING|CHR|CLASSIFIER|COALESCE|COLLECT|COLLECT_LIST|COLLECT_SET|CONCAT|CONCAT_WS|CONTEXT_NGRAMS|CONV|CONVERT_TZ|CORR|COS|COSH|COT|COUNT|COVAR_POP|COVAR_SAMP|CRC32|CREATE_UNION|CUME_DIST|CUMULATE|CURRENT_DATABASE|CURRENT_DATE|CURRENT_ROW_TIMESTAMP|CURRENT_TIME|CURRENT_TIMESTAMP|CURRENT_USER|CURRENT_WATERMARK|DATEDIFF|DATE_ADD|DATE_FORMAT|DATE_SUB|DAY|DAYOFMONTH|DECODE|DEGREES|DENSE_RANK|DESCRIPTOR|E|ELEMENT|ELT|ENCODE|ENDSWITH|EXP|EXPLODE|EXTRACT|FACTORIAL|FIND_IN_SET|FIRST_VALUE|FLOOR|FORMAT_NUMBER|FROM_UNIXTIME|FROM_UTC_TIMESTAMP|GET_JSON_OBJECT|GREATEST|GROUPING|GROUPING_ID|GROUP_ID|HASH|HEX|HISTOGRAM_NUMERIC|HOP_END|HOP_PROCTIME|HOP_ROWTIME|HOP_START|HOUR|IF|IFNULL|INITCAP|INLINE|INSTR|IN_FILE|ISNOTNULL|ISNULL|JAVA_METHOD|JSON_ARRAY|JSON_ARRAYAGG|JSON_EXISTS|JSON_OBJECT|JSON_OBJECTAGG|JSON_QUERY|JSON_QUOTE|JSON_STRING|JSON_TUPLE|JSON_UNQUOTE|JSON_VALUE|LAG|LAST_DAY|LAST_VALUE|LCASE|LEAD|LEAST|LEFT|LENGTH|LEVENSHTEIN|LISTAGG|LN|LOCATE|LOG|LOG10|LOG2|LOWER|LPAD|LTRIM|MAP|MAP_ENTRIES|MAP_FROM_ARRAYS|MAP_KEYS|MAP_UNION|MAP_VALUES|MATCH_PROCTIME|MATCH_ROWTIME|MAX|MD5|MIN|MINUTE|ML_PREDICT|MOD|MONTH|MONTHS_BETWEEN|NAMED_STRUCT|NEGATIVE|NEXT_DAY|NGRAMS|NOW|NTILE|NULLIF|NVL|OBJECT_OF|OBJECT_UPDATE|OVER|OVERLAY|PARSE_JSON|PARSE_URL|PARSE_URL_TUPLE|PERCENTILE|PERCENTILE_APPROX|PERCENT_RANK|PI|PMOD|POSEXPLODE|POSITION|POSITIVE|POW|POWER|PREV|PRINTF|PROCTIME|QUARTER|RADIANS|RAND|RANK|REFLECT|REGEXP|REGEXP_COUNT|REGEXP_EXTRACT|REGEXP_EXTRACT_ALL|REGEXP_INSTR|REGEXP_REPLACE|REGEXP_SUBSTR|REPEAT|REPLACE|REVERSE|RIGHT|ROUND|ROWTIME|ROW_NUMBER|RPAD|RTRIM|SECOND|SENTENCES|SESSION_END|SESSION_PROCTIME|SESSION_ROWTIME|SESSION_START|SHA|SHA1|SHA2|SHA224|SHA256|SHA384|SHA512|SHIFTLEFT|SHIFTRIGHT|SHIFTRIGHTUNSIGNED|SIGN|SIMILAR|SIN|SINH|SIZE|SORT_ARRAY|SOUNDEX|SOURCE_WATERMARK|SPACE|SPLIT|SQRT|STACK|STARTSWITH|STDDEV_POP|STDDEV_SAMP|STRUCT|STR_TO_MAP|SUBSTR|SUBSTRING|SUBSTRING_INDEX|SUM|SUM0|TAN|TANH|TIMESTAMPADD|TO_DATE|TO_TIMESTAMP|TO_TIMESTAMP_LTZ|TO_UTC_TIMESTAMP|TRANSLATE|TRIM|TRUNC|TRUNCATE|TRY_CAST|TRY_PARSE_JSON|TUMBLE_END|TUMBLE_PROCTIME|TUMBLE_ROWTIME|TUMBLE_START|TYPEOF|UCASE|UNBASE64|UNHEX|UNIX_TIMESTAMP|UNNEST|UPPER|URL_DECODE|URL_ENCODE|UUID|VARIANCE|VAR_POP|VAR_SAMP|VECTOR_SEARCH|WEEKOFYEAR|XPATH|XPATH_BOOLEAN|XPATH_DOUBLE|XPATH_FLOAT|XPATH_INT|XPATH_LONG|XPATH_NUMBER|XPATH_SHORT|XPATH_STRING|YEAR"
    );

    var dataTypes = (
        "ARRAY|BIGINT|BINARY|BOOLEAN|BYTES|CHAR|CHARACTER|DATE|DEC|DECIMAL|DELIMITED|DOUBLE|FLOAT|INT|INTEGER|JSONFILE|MAP|MULTISET|NUMERIC|PRECISION|RAW|RCFILE|REAL|ROW|SEQUENCEFILE|SERDE|SMALLINT|STRING|STRUCT|STRUCTURED|TEXTFILE|TIME|TIMESTAMP|TIMESTAMP_LTZ|TINYINT|UNIONTYPE|VARBINARY|VARCHAR|VARIANT"
    );

    var keywordMapper = this.createKeywordMapper({
        "support.function": builtinFunctions,
        "keyword": keywords,
        "constant.language": builtinConstants,
        "storage.type": dataTypes
    }, "identifier", true);

    this.$rules = {
      start: [
        {
            token : "comment",
            regex : "--.*$"
        },  {
            token : "comment",
            start : "/\\*",
            end : "\\*/"
        }, {
            token : "string",           // " string
            regex : '".*?"'
        }, {
            token : "string",           // ' string
            regex : "'.*?'"
        }, {
            token : "constant.numeric", // float
            regex : "[+-]?\\d+(?:(?:\\.\\d*)?(?:[eE][+-]?\\d+)?)?\\b"
        }, {
            token : keywordMapper,
            regex : "[a-zA-Z_$][a-zA-Z0-9_$]*\\b"
        }, {
            token : "keyword.operator",
            regex : "\\+|\\-|\\/|\\/\\/|%|<@>|@>|<@|&|\\^|~|<|>|<=|=>|==|!=|<>|="
        }, {
            token : "paren.lparen",
            regex : "[\\(]"
        }, {
            token : "paren.rparen",
            regex : "[\\)]"
        }, {
            token : "text",
            regex : "\\s+"
        }
      ]
    };

    this.normalizeRules();
  };

  FlinkHighlightRules.metaData = {
    fileTypes: ["flink", "ql"],
    name: "Flink",
    scopeName: "source.flink"
  };

  oop.inherits(FlinkHighlightRules, TextHighlightRules);

  exports.FlinkHighlightRules = FlinkHighlightRules;
});

ace.define("ace/mode/folding/cstyle",["require","exports","module","ace/lib/oop","ace/range","ace/mode/folding/fold_mode"], function(require, exports, module) {
"use strict";

var oop = require("../../lib/oop");
var Range = require("../../range").Range;
var BaseFoldMode = require("./fold_mode").FoldMode;

var FoldMode = exports.FoldMode = function(commentRegex) {
    if (commentRegex) {
        this.foldingStartMarker = new RegExp(
            this.foldingStartMarker.source.replace(/\|[^|]*?$/, "|" + commentRegex.start)
        );
        this.foldingStopMarker = new RegExp(
            this.foldingStopMarker.source.replace(/\|[^|]*?$/, "|" + commentRegex.end)
        );
    }
};
oop.inherits(FoldMode, BaseFoldMode);

(function() {
    
    this.foldingStartMarker = /(\{|\[)[^\}\]]*$|^\s*(\/\*)/;
    this.foldingStopMarker = /^[^\[\{]*(\}|\])|^[\s\*]*(\*\/)/;
    this.singleLineBlockCommentRe= /^\s*(\/\*).*\*\/\s*$/;
    this.tripleStarBlockCommentRe = /^\s*(\/\*\*\*).*\*\/\s*$/;
    this.startRegionRe = /^\s*(\/\*|\/\/)#?region\b/;
    this._getFoldWidgetBase = this.getFoldWidget;
    this.getFoldWidget = function(session, foldStyle, row) {
        var line = session.getLine(row);
    
        if (this.singleLineBlockCommentRe.test(line)) {
            if (!this.startRegionRe.test(line) && !this.tripleStarBlockCommentRe.test(line))
                return "";
        }
    
        var fw = this._getFoldWidgetBase(session, foldStyle, row);
    
        if (!fw && this.startRegionRe.test(line))
            return "start"; // lineCommentRegionStart
    
        return fw;
    };

    this.getFoldWidgetRange = function(session, foldStyle, row, forceMultiline) {
        var line = session.getLine(row);
        
        if (this.startRegionRe.test(line))
            return this.getCommentRegionBlock(session, line, row);
        
        var match = line.match(this.foldingStartMarker);
        if (match) {
            var i = match.index;

            if (match[1])
                return this.openingBracketBlock(session, match[1], row, i);
                
            var range = session.getCommentFoldRange(row, i + match[0].length, 1);
            
            if (range && !range.isMultiLine()) {
                if (forceMultiline) {
                    range = this.getSectionRange(session, row);
                } else if (foldStyle != "all")
                    range = null;
            }
            
            return range;
        }

        if (foldStyle === "markbegin")
            return;

        var match = line.match(this.foldingStopMarker);
        if (match) {
            var i = match.index + match[0].length;

            if (match[1])
                return this.closingBracketBlock(session, match[1], row, i);

            return session.getCommentFoldRange(row, i, -1);
        }
    };
    
    this.getSectionRange = function(session, row) {
        var line = session.getLine(row);
        var startIndent = line.search(/\S/);
        var startRow = row;
        var startColumn = line.length;
        row = row + 1;
        var endRow = row;
        var maxRow = session.getLength();
        while (++row < maxRow) {
            line = session.getLine(row);
            var indent = line.search(/\S/);
            if (indent === -1)
                continue;
            if  (startIndent > indent)
                break;
            var subRange = this.getFoldWidgetRange(session, "all", row);
            
            if (subRange) {
                if (subRange.start.row <= startRow) {
                    break;
                } else if (subRange.isMultiLine()) {
                    row = subRange.end.row;
                } else if (startIndent == indent) {
                    break;
                }
            }
            endRow = row;
        }
        
        return new Range(startRow, startColumn, endRow, session.getLine(endRow).length);
    };
    this.getCommentRegionBlock = function(session, line, row) {
        var startColumn = line.search(/\s*$/);
        var maxRow = session.getLength();
        var startRow = row;
        
        var re = /^\s*(?:\/\*|\/\/|--)#?(end)?region\b/;
        var depth = 1;
        while (++row < maxRow) {
            line = session.getLine(row);
            var m = re.exec(line);
            if (!m) continue;
            if (m[1]) depth--;
            else depth++;

            if (!depth) break;
        }

        var endRow = row;
        if (endRow > startRow) {
            return new Range(startRow, startColumn, endRow, line.length);
        }
    };

}).call(FoldMode.prototype);

});

ace.define("ace/mode/folding/sqlserver",["require","exports","module","ace/lib/oop","ace/range","ace/mode/folding/cstyle"], function(require, exports, module) {
"use strict";

var oop = require("../../lib/oop");
var Range = require("../../range").Range;
var BaseFoldMode = require("./cstyle").FoldMode;

var FoldMode = exports.FoldMode = function() {};

oop.inherits(FoldMode, BaseFoldMode);

(function() {
    
    this.foldingStartMarker = /(\bCASE\b|\bBEGIN\b)|^\s*(\/\*)/i;
    this.startRegionRe = /^\s*(\/\*|--)#?region\b/;
    
    this.getFoldWidgetRange = function(session, foldStyle, row, forceMultiline) {
        var line = session.getLine(row);
    
        if (this.startRegionRe.test(line)) return this.getCommentRegionBlock(session, line, row);
    
        var match = line.match(this.foldingStartMarker);
        if (match) {
            var i = match.index;
            if (match[1]) return this.getBeginEndBlock(session, row, i, match[1]);
    
            var range = session.getCommentFoldRange(row, i + match[0].length, 1);
            if (range && !range.isMultiLine()) {
                if (forceMultiline) {
                    range = this.getSectionRange(session, row);
                }
                else if (foldStyle != "all") range = null;
            }
    
            return range;
        }
    
        if (foldStyle === "markbegin") return;
        return;
    };
    this.getBeginEndBlock = function(session, row, column, matchSequence) {
        var start = {
            row: row,
            column: column + matchSequence.length
        };
        var maxRow = session.getLength();
        var line;
    
        var depth = 1;
        var re = /(\bCASE\b|\bBEGIN\b)|(\bEND\b)/i;
        while (++row < maxRow) {
            line = session.getLine(row);
            var m = re.exec(line);
            if (!m) continue;
            if (m[1]) depth++;
            else depth--;
    
            if (!depth) break;
        }
        var endRow = row;
        if (endRow > start.row) {
            return new Range(start.row, start.column, endRow, line.length);
        }
    };

}).call(FoldMode.prototype);

});

ace.define("ace/mode/flink",["require","exports","module","ace/lib/oop","ace/mode/text","ace/mode/flink_highlight_rules","ace/mode/folding/sqlserver"], function(require, exports, module) {
"use strict";

var oop = require("../lib/oop");
var TextMode = require("./text").Mode;
var FlinkHighlightRules = require("./flink_highlight_rules").FlinkHighlightRules;
var FoldMode = require("./folding/sqlserver").FoldMode;

var Mode = function() {
    this.HighlightRules = FlinkHighlightRules;
    this.foldingRules = new FoldMode();
};
oop.inherits(Mode, TextMode);

(function() {
    this.lineCommentStart = "--";
    this.$id = "ace/mode/flink"

    this.getCompletions = function(state, session, pos, prefix) {
        var keywords = this.$keywordList || this.$createKeywordList();
        return keywords.map(function (word) {
            return {
                ignoreCase: true,
                name: word,
                value: word,
                upperCaseValue: word.toUpperCase(),
                score: 1,
                meta: "keyword"
            };
        });
    };
}).call(Mode.prototype);

exports.Mode = Mode;
});
