grammar ChronoStream;

options {
    caseInsensitive = true;
}

document
    : pipeline* EOF
    ;

pipeline
    : PIPELINE name=IDENT LBRACE
        sourceDecl
        descriptionDecl?
        filterDecl?
        groupDecl?
        windowDecl?
        aggregateDecl?
        emitDecl?
        sinkDecl
      RBRACE
    ;

sourceDecl
    : SOURCE sourceName=IDENT
    ;

descriptionDecl
    : DESCRIPTION description=STRING
    ;

filterDecl
    : FILTER expression
    ;

groupDecl
    : GROUP BY field (COMMA field)*
    ;

windowDecl
    : WINDOW windowSpec
    ;

windowSpec
    : TUMBLING tumbling=spanDuration
    | SLIDING sliding=spanDuration EVERY slide=spanDuration
    ;

aggregateDecl
    : AGGREGATE aggregation (COMMA aggregation)*
    ;

aggregation
    : function=aggregateFunction LPAREN argument=expression? RPAREN AS alias=IDENT
    ;

emitDecl
    : EMIT WHERE expression
    ;

sinkDecl
    : SINK sinkSpec
    ;

sinkSpec
    : LOG
    | STDOUT
    | FILE LPAREN path=STRING RPAREN
    ;

aggregateFunction
    : AVG
    | MIN
    | MAX
    | SUM
    | COUNT
    | STDDEV
    ;

spanDuration
    : DURATION
    ;

field
    : IDENT
    ;

expression
    : orExpression
    ;

orExpression
    : andExpression (OR andExpression)*
    ;

andExpression
    : notExpression (AND notExpression)*
    ;

notExpression
    : NOT notExpression
    | comparison
    ;

comparison
    : additive ((EQ | NE | LT | LE | GT | GE) additive)?
    ;

additive
    : multiplicative ((PLUS | MINUS) multiplicative)*
    ;

multiplicative
    : unary ((STAR | SLASH | PERCENT) unary)*
    ;

unary
    : MINUS unary
    | primary
    ;

primary
    : LPAREN expression RPAREN
    | NUMBER
    | STRING
    | TRUE
    | FALSE
    | functionCall
    | field
    ;

functionCall
    : function=scalarFunction LPAREN (expression (COMMA expression)*)? RPAREN
    ;

scalarFunction
    : ABS
    | SQRT
    | LOG10
    | LOG
    | EXP
    | ROUND
    | FLOOR
    | CEIL
    | CLAMP
    | POW
    | MIN
    | MAX
    ;

PIPELINE: 'pipeline';
SOURCE: 'source';
DESCRIPTION: 'description';
FILTER: 'filter';
GROUP: 'group';
BY: 'by';
WINDOW: 'window';
TUMBLING: 'tumbling';
SLIDING: 'sliding';
EVERY: 'every';
AGGREGATE: 'aggregate';
EMIT: 'emit';
WHERE: 'where';
SINK: 'sink';
LOG: 'log';
STDOUT: 'stdout';
FILE: 'file';
AS: 'as';

AVG: 'avg';
MIN: 'min';
MAX: 'max';
SUM: 'sum';
COUNT: 'count';
STDDEV: 'stddev';

ABS: 'abs';
SQRT: 'sqrt';
LOG10: 'log10';
EXP: 'exp';
ROUND: 'round';
FLOOR: 'floor';
CEIL: 'ceil';
CLAMP: 'clamp';
POW: 'pow';

TRUE: 'true';
FALSE: 'false';

AND: 'and' | '&&';
OR: 'or' | '||';
NOT: 'not' | '!';

EQ: '==' | '=';
NE: '!=' | '<>';
LE: '<=';
GE: '>=';
LT: '<';
GT: '>';

PLUS: '+';
MINUS: '-';
STAR: '*';
SLASH: '/';
PERCENT: '%';

LPAREN: '(';
RPAREN: ')';
LBRACE: '{';
RBRACE: '}';
COMMA: ',';

DURATION
    : DIGIT+ ('ms' | 's' | 'm' | 'h')
    ;

NUMBER
    : DIGIT+ ('.' DIGIT+)? ('e' [+-]? DIGIT+)?
    ;

STRING
    : '"' ('\\' ~[\r\n] | ~["\\\r\n])* '"'
    ;

IDENT
    : [a-z_] [a-z_0-9]*
    ;

WS
    : [ \t\r\n]+ -> skip
    ;

LINE_COMMENT
    : '//' ~[\r\n]* -> skip
    ;

BLOCK_COMMENT
    : '/*' .*? '*/' -> skip
    ;

fragment DIGIT
    : [0-9]
    ;

