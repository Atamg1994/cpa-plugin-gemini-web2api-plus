package adapter

import (
	"fmt"
	"regexp"
	"strings"
)

// toolQuotaClaims matches sentences claiming tool call quota is exhausted, zero, or tools cannot be invoked (exhaustion/zero/negation co-occurring with tool terms in the same sentence)
var toolQuotaClaims = []*regexp.Regexp{
	regexp.MustCompile(`(无法|不能|没法|没有办法)[^。！？\n]{0,6}(调用|使用)[^。！？\n]{0,6}工具`),
	regexp.MustCompile(`(?i)\b(cannot|can't|can not|unable to|no longer able to)\s+(call|use|invoke)\s+(the\s+|any\s+)?tools?\b`),
	regexp.MustCompile("(工具|函数|调用)[^。！？\\n]{0,12}(次数|额度|配额|上限|限额)[^。！？\\n]{0,12}(用尽|耗尽|用完|已经?达|为 ?`?0|剩余 ?`?0|只剩 ?`?0)"),
	regexp.MustCompile("剩余[^。！？\\n]{0,12}(工具|调用)[^。！？\\n]{0,8}(额度|次数)[^。！？\\n]{0,6}`?0"),
	regexp.MustCompile("(已经?|由于|因为)达到?了?[^。！？\\n]{0,6}(工具|函数)[^。！？\\n]{0,4}调用[^。！？\\n]{0,4}(次数|额度|配额)?(上限|限制|限额)"),
	regexp.MustCompile(`(?i)(tool|function)[ -]?(calls?|uses?|usage|invocations?)[^.!?\n]{0,40}(limit|quota|budget|allowance)[^.!?\n]{0,30}(reached|exhausted|exceeded|used up|hit|depleted)`),
	regexp.MustCompile(`(?i)(exhausted|used up|run out of|ran out of)[^.!?\n]{0,40}(tool|function)[ -]?(calls?|uses?)`),
	regexp.MustCompile(`(?i)(maximum|max) (allowed |number of )?(tool|function)[ -]?(calls?|uses?|usage)[^.!?\n]{0,30}(reached|exhausted|exceeded|hit)`),
	regexp.MustCompile(`(?i)(reached|hit|exceeded) the (maximum|max|limit)[^.!?\n]{0,30}(tool|function)[ -]?(calls?|uses?)`),
	regexp.MustCompile(`(?i)(no|zero|0) (more |remaining )?(tool|function)[ -]?calls? (left|remaining|available)`),
}

// toolRefusalPredicate matches predicates claiming inability or lack of permission to access or execute, allowing an intra-clause adverbial between negation and action
var toolRefusalPredicate = regexp.MustCompile(`(?i)(无法|不能|没有办法|没法|不具备|没有权限|无权)[^。！？；，,\n]{0,20}(访问|执行|读取|查看|操作|运行|连接|获取|调用|打开|写入|修改|删除)|\bi (cannot|can't|can not|am unable to|'m unable to|am not able to|do not have access|don't have access|have no access)|\b(cannot|can't|unable to) (directly )?(access|execute|run|read|open|modify|write)\b`)

// toolRefusalTarget matches the deflected target: the user's local environment
var toolRefusalTarget = regexp.MustCompile(`(?i)本地|本机|文件系统|终端|命令行|操作系统|(你|您)的(电脑|设备|系统|环境|文件)|local (files?|machine|computer|environment|system)|file ?system|your (computer|machine|device|system|files|environment|terminal)|terminal|shell|command line`)

// toolRefusalMaxRunes is the maximum reply length classified as a capability refusal; longer replies are normal answers
const toolRefusalMaxRunes = 1200

// misreportsTools reports whether a reply with no tool calls claims tool call quota is exhausted or refuses on grounds of lacking local environment access
func misreportsTools(text string) bool {
	if matches(toolQuotaClaims, text) {
		return true
	}
	return len([]rune(text)) <= toolRefusalMaxRunes && toolRefusalPredicate.MatchString(text) && toolRefusalTarget.MatchString(text)
}

// toolExcuseOpening reports whether the opening of the reply contains a quota-claim or refusal predicate, holding text back until reply completion to decide
func toolExcuseOpening(text string) bool {
	return matches(toolQuotaClaims, text) || toolRefusalPredicate.MatchString(text)
}

// toolCorrection returns the correction note appended to the prompt on regeneration, listing the actual available tool names for this request
func (b ToolBridge) toolCorrection() string {
	names := make([]string, 0, len(b.Definitions))
	for _, definition := range b.Definitions {
		names = append(names, definition.Name)
	}
	return fmt.Sprintf("The previous reply claimed that tool call quota is exhausted or tools cannot be used. This is false and that reply is void: available tools are executed by the client in the user's environment with no call limit, and quota notices for built-in Gemini Web tools do not apply to them. Available tools: %s. The assistant will now output the calls needed to complete the task following the Tool Protocol.", strings.Join(names, ", "))
}
