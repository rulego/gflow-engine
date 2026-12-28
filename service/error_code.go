/*
 * Copyright 2025 The RuleGo Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package service

import "errors"

// CodedError 携带稳定机器码与结构化参数的引擎业务错误。
// 宿主按 Code/Params 映射本地化文案；Message 仅作为日志/兜底展示。
// Sentinel 用于 errors.Is 分类，与既有哨兵体系兼容。
type CodedError struct {
	Sentinel error
	Code     string
	Params   map[string]any
	Message  string
}

func (e *CodedError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Sentinel != nil {
		return e.Sentinel.Error()
	}
	return e.Code
}

func (e *CodedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Sentinel
}

// NewCodedError 构造带码错误；sentinel 用于 errors.Is 分类，code 为稳定机器码。
func NewCodedError(sentinel error, code, message string, params map[string]any) error {
	return &CodedError{Sentinel: sentinel, Code: code, Params: params, Message: message}
}

// ErrorCodeOf 从 err 链路提取 CodedError 的 code 与 params；非 CodedError 或空码返回空/false。
func ErrorCodeOf(err error) (code string, params map[string]any, ok bool) {
	var coded *CodedError
	if errors.As(err, &coded) && coded != nil && coded.Code != "" {
		return coded.Code, coded.Params, true
	}
	return "", nil, false
}
