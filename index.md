---
layout: default
lectures:
  - _posts/2026-07-27-stream-lecture-1-dag-and-loop.md
  - _posts/2026-10-28-stream-lecture-2-loops-and-unbounded-computation.md
  - _posts/2026-08-05-stream-lecture-2-time-state-and-fault-tolerance.md
  - _posts/2026-11-09-stream-lecture-4-incremental-computation-in-loops.md
---

# 流计算基础

这四篇写给熟悉数据库、想理解流计算的读者。先看数据依赖怎样决定并行度，再看循环、迟到数据和故障如何影响结果，最后讨论输入改变后怎样增量更新。

<ol>
{% for path in page.lectures %}
  {% assign lecture = site.posts | where: 'path', path | first %}
  <li><a href="{{ lecture.url | relative_url }}">{{ lecture.title | split: '）：' | last | escape }}</a></li>
{% endfor %}
</ol>

## 配套资料

- [从数据库看流计算]({{ '/slides/flink-for-db-developers.html' | relative_url }}) · 写给数据库开发者的 Flink 入门，18 页幻灯片。
- [DBSP 教程《从变化流到增量运行时》]({{ '/dbsp-ivm/' | relative_url }}) · 我的 OceanBase 同事李金懋制作的 12 课教程。读第四篇时，可以对照第 7 课的去重和第 11 课的递归。

## 写作中

[从 EOS 的状态订阅到可以独立调度的增量计算](https://github.com/qingzhu521/qingzhu521.github.io/tree/main/notes/eos-fluss#readme) · 两篇文章的概要，从网络设备里的慢读者讲到 Fluss 与 Differential Dataflow。

## 其他文章

<ul>
{% for post in site.posts %}
  {% unless page.lectures contains post.path %}
  <li><a href="{{ post.url | relative_url }}">{{ post.title | escape }}</a></li>
  {% endunless %}
{% endfor %}
</ul>

## 最近更新

{% assign updates = site.posts
  | group_by_exp: 'post', "site.data.post_updates[post.path] | default: post.date | date: '%s'"
  | sort: 'name' | reverse %}
<ul>
{% for update in updates %}
  {% for post in update.items %}
    {% assign updated = site.data.post_updates[post.path] | default: post.date %}
    <li><a href="{{ post.url | relative_url }}">{{ post.title | escape }}</a> · <time datetime="{{ updated | date_to_xmlschema }}">{{ updated | date: "%Y-%m-%d" }}</time></li>
  {% endfor %}
{% endfor %}
</ul>

[订阅 RSS]({{ '/feed.xml' | relative_url }})
