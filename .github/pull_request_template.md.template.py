from enum import (
    Enum,
    auto,
)
from itertools import (
    chain,
    count,
)
import json
from pathlib import (
    Path,
)
import re
from string import (
    ascii_uppercase,
)
import sys
import textwrap
from typing import (
    AbstractSet,
    Iterable,
    Literal,
    Mapping,
    NotRequired,
    Protocol,
    Sequence,
    TypedDict,
    cast,
    get_args,
)

import attrs
from furl import (
    furl,
)
from more_itertools import (
    flatten,
    one,
    stagger,
    unzip,
)

from azul import (
    Deployment,
    config,
)
from azul.lib import (
    R,
    cache,
)
from azul.lib.collections import (
    OrderedSet,
)
from azul.lib.functions import (
    iif,
)
from azul.lib.strings import (
    back_quote as bq,
    join_grammatically,
)
from azul.modules import (
    load_script,
)
from azul.template import (
    emit_text,
)

type ItemType = Literal['h1', 'h2', 'p', 'comment', 'cli', 'li']


class Item(TypedDict):
    #: The kind of the item: `h1` and `h2` for headings, `p` for a paragraph,
    #: `comment` for an HTML comment, `cli` for a checklist item, and `li` for a
    #: list item without a checkbox. An `h2` heading starts a section.
    #:
    type: ItemType

    #: The body of the item, in Markdown.
    #:
    content: str

    #: A remark, usually an escape hatch, rendered in small print after the
    #: content of a checklist item. Only checklist items have this member.
    #:
    alt: NotRequired[str | None]

    #: The letter of the section an `h2` heading starts. It prefixes the number
    #: of every checklist item in that section, as in `S01`. Only `h2` headings
    #: have this member.
    #:
    label: NotRequired[str]

    #: A name by which other items can refer to this one. A `<ref name/>` in
    #: their content or remark becomes the number of this item, as in `S01`.
    #: Only checklist items have this member.
    #:
    ref: NotRequired[str]

    #: The number of a checklist item, as in `S01`, assigned by the generator.
    #:
    number: NotRequired[str]


class Handler(Protocol):

    def __call__(self, i: Item, j: Item | None) -> Iterable[str]:
        """
        :param i: the checklist item
        :param j: the preceding checklist item
        :return: lines of Markdown code to emit
        """


#: An item is really an `Item`, but the ones a caller builds conditionally are
#: empty when the condition doesn't hold, and those it builds through a helper
#: lose their literal type on the way, leaving nothing for a checker to match
#: against a `TypedDict`. `non_empty_items` below narrows what survives.
#:
LooseItem = Mapping[str, str | None]


def emit_checklist(checklist: Iterable[LooseItem]):
    def comment(i: Item, _) -> Iterable[str]:
        return '<!--', *wrap(i), '-->'

    def p(i: Item, _) -> Iterable[str]:
        return '', *wrap(i)

    def h1(i: Item, _) -> Iterable[str]:
        return '', '', '## ' + text(i['content'])

    def h2(i: Item, _) -> Iterable[str]:
        return '', '', '### ' + text(i['content'])

    def cli(i: Item, j: Item | None) -> Iterable[str]:
        alt = i.get('alt')
        if alt is None:
            alt = ''
        else:
            alt = ' <sub>' + text(alt) + '</sub>'
        return *margin(i, j), '- [ ] `' + i['number'] + '` ' + text(i['content']) + alt

    def li(i: Item, j: Item | None) -> Iterable[str]:
        return *margin(i, j), '- ' + i['content']

    handlers = {k: cast(Handler, v) for k, v in locals().items() if callable(v)}
    assert handlers.keys() == set(get_args(ItemType.__value__)), R(
        'Item types and handlers differ', handlers.keys())

    def margin(i: Item, j: Item | None) -> Iterable[str]:
        return [] if j and j['type'] == i['type'] else ['']

    def wrap(i: Item) -> Iterable[str]:
        return textwrap.wrap(text(i['content']), 80)

    # Items are labelled with the letter of the section they occur in. Each
    # section carries its own letter so that a section has the same letter in
    # every template it occurs in, even though not every template has every
    # section, and a section occurs at different positions in different ones.
    # `I` and `O` are not used, so that a label can't be mistaken for one of
    # the all-digit labels that preceded this scheme.
    alphabet = ascii_uppercase.replace('I', '').replace('O', '')
    letter = None
    letters = set()
    numbers = None

    def start_section(section: str) -> None:
        nonlocal letter, numbers
        assert section in alphabet, ('section label is not a usable letter', section)
        assert section not in letters, ('duplicate section label', section)
        letters.add(section)
        letter, numbers = section, count(1)

    def number() -> str:
        assert letter is not None, 'checklist item outside of any section'
        return f'{letter}{next(numbers):02d}'

    refs: dict[str, str] = {}

    def numbered(items: Iterable[Item]) -> Iterable[Item]:
        for i in items:
            if i['type'] == 'h2':
                start_section(i['label'])
            elif i['type'] == 'cli':
                i = {**i, 'number': number()}
                ref = i.get('ref')
                if ref is not None:
                    assert ref not in refs, ('duplicate reference', ref)
                    refs[ref] = i['number']
            yield i

    footnotes = {}
    footnote_re = re.compile(r'<footnote ([^/]+)/>')
    ref_re = re.compile(r'<ref ([^/]+)/>')

    def text(content: str) -> str:
        return ref_re.sub(resolve, footnote_re.sub(sup, content))

    def resolve(m: re.Match) -> str:
        ref = m.group(1)
        assert ref in refs, ('dangling reference', ref)
        return refs[ref]

    def sup(m: re.Match) -> str:
        s = footnotes.setdefault(m.group(1), str(len(footnotes) + 1))
        return '<sup>' + s + '</sup>'

    with emit_text() as f:
        non_empty_items: Iterable[Item] = filter(bool, checklist)
        # Number all items before emitting any, so that an item can refer to
        # one that follows it
        numbered_items = list(numbered(non_empty_items))
        item_pairs = stagger(numbered_items, offsets=(0, -1))
        lines = flatten(handlers[i['type']](i, j) for i, j in item_pairs)
        f.writelines(line + '\n' for line in lines)


dir = 'PULL_REQUEST_TEMPLATE'

#: The objects of a partial reindex, in the order in which they are indexed
#:
indexed_objects = ['sources', 'catalogs']

#: The modifiers of the label `reindex:…` of a deployment. Without any of them,
#: that label calls for a full reindex. The checklist items follow the order of
#: the entries: deindexing precedes indexing, so that a source can be replaced.
#:
reindex_modifiers = {
    # The label that modifies the reindex:{deployment} label
    f'{prefix}:{noun}': (
        # The operator action for the checklist item
        f'{verbed} the {noun} specified in the notes',
        # The notes reference
        f'{noun} to {verb}'
    )
    for prefix, nouns in [
        ('deindex', reversed(indexed_objects)),
        ('reindex', indexed_objects)
    ]
    for noun in nouns
    for verb, verbed in [
        # Deindexing a catalog means deleting it
        ('delete', 'deleted') if (prefix, noun) == ('deindex', 'catalogs') else
        ('deindex', 'deindexed') if prefix == 'deindex' else
        ('index', 'indexed')
    ]
}

custom_images = {
    alias: image['url']
    for alias, image in config.docker_images.items()
    if image.get('is_custom') is True
}


class P(Enum):
    """
    The procedures by which a pull request is deployed.
    """

    #: To a deployment in stand-alone mode
    #:
    stand_alone = 'stand-alone'

    #: In place, to the live instance of a deployment in blue-green mode
    #:
    in_place = 'in-place'

    #: To the resting instance of a deployment in blue-green mode, which then
    #: becomes live, while the other instance comes to rest
    #:
    blue_green = 'blue-green'

    def qualify(self, noun: str, article: bool = False) -> str:
        """
        The given noun, qualified with this procedure, and preceded by an
        indefinite article if requested. Templates for stand-alone deployments
        predate the other procedures, and their descriptions don't mention it.

        >>> P.stand_alone.qualify('promotion PR', article=True)
        'a promotion PR'

        >>> P.in_place.qualify('promotion PR', article=True)
        'an in-place promotion PR'

        >>> P.blue_green.qualify('hotfix PRs')
        'blue-green hotfix PRs'
        """
        phrase = noun if self is P.stand_alone else self.value + ' ' + noun
        if article:
            phrase = ('an ' if phrase[0] in 'aeiou' else 'a ') + phrase
        return phrase


@attrs.frozen
class T:
    """
    The target branch of a PR, and the procedure by which the PR is deployed.
    """
    branch: str
    procedure: P

    @property
    def alias(self) -> str:
        """
        The deployment in blue-green mode whose instance the PR is deployed to.
        """
        assert self.procedure is not P.stand_alone, self
        return label_name(self.branch)

    @property
    def this_instance(self) -> str:
        """
        The instance of a deployment in blue-green mode that the PR is deployed
        to.
        """
        assert self.procedure is not P.stand_alone, self
        return self.branch

    @property
    def other_instance(self) -> str:
        """
        The instance of a deployment in blue-green mode that the PR is not
        deployed to.
        """
        assert self.procedure is not P.stand_alone, self
        alias = Deployment(self.branch).alias
        return one(
            d.name
            for d in Deployment.all()
            if d.alias_of_instance == alias and d.name != self.branch
        )


class K(Enum):
    """
    The kinds of pull requests this script emits templates for, along with their
    specific treatments, effects and conventions.
    """
    default = auto()
    promotion = auto()
    hotfix = auto()
    backport = auto()
    upgrade = auto()

    @property
    def targets_by_path(self) -> dict[Path, T]:
        """
        Maps the path of each template of this type to the target of the PRs
        that use it.
        """
        result = {}
        for target_branch in self.target_branches:
            for procedure in self.procedures(target_branch):
                name = 'pull_request_template' if self is K.default else self.name
                if procedure is P.blue_green:
                    name = 'blue-green-' + name
                name += '.md'
                if target_branch != 'develop':
                    name = target_branch + '-' + name
                path = Path(name)
                if self is not K.default:
                    path = Path(dir) / path
                assert path not in result, (path, result)
                result[path] = T(branch=target_branch, procedure=procedure)
        return result

    @property
    def files(self) -> AbstractSet[str]:
        return OrderedSet(p.name for p in self.targets_by_path.keys())

    @property
    def target_branches(self) -> AbstractSet[str]:
        return OrderedSet(['anvilprod', 'anvilprod1', 'anvilprod2', 'prod']
                          if self in (K.promotion, K.hotfix) else
                          ['develop'])

    def procedures(self, target_branch: str) -> Sequence[P]:
        """
        The procedures that PRs of this type may follow when they target the
        given branch. There is one template for each.
        """
        if self in (K.promotion, K.hotfix) and self.is_instance_branch(target_branch):
            return [P.in_place, P.blue_green]
        else:
            return [P.stand_alone]

    def is_instance_branch(self, target_branch: str) -> bool:
        return any(
            Deployment(d).is_instance
            for d in self.target_deployments(target_branch)
        )

    @property
    def issues(self):
        plural = self in (K.default, K.backport)

        class S(str):

            def __call__(self, then, otherwise):
                return then if plural else otherwise

        return S('issue' + iif(plural, 's'))

    def target_deployments(self, target_branch: str) -> Mapping[str, str | None]:
        """
        Returns a mapping between 1) the name of each main deployment the given
        branch can be deployed to and 2) the name of the respective sandbox
        deployment in which PR branches targeting that branch are tested first.
        """
        return {
            'develop': {
                'dev': 'sandbox',
                'anvildev': 'anvilbox'
            },
            'anvilprod': {
                'anvilprod': 'hammerbox'
            },
            'anvilprod1': {
                'anvilprod1': 'hammerbox'
            },
            'anvilprod2': {
                'anvilprod2': 'hammerbox'
            },
            'prod': {
                # There currently is no sandbox for production deployments
                'prod': None
            }
        }[target_branch]

    def affected_deployments(self, target_branch: str) -> AbstractSet[str]:
        """
        The names of the deployments that the PR affects, as used in the
        names of labels, so that the instances of a deployment in blue-green
        mode are represented by their alias.

        >>> K.promotion.affected_deployments('anvilprod1')
        OrderedSet(['anvilprod'])

        >>> K.default.affected_deployments('develop')
        OrderedSet(['dev', 'anvildev', 'anvilprod', 'prod'])
        """
        return OrderedSet(chain(
            map(label_name, self.target_deployments(target_branch).keys()),
            self.downstream_deployments(target_branch)
        ))

    def component_deployments(self, target_branch: str) -> AbstractSet[str]:
        """
        The deployments whose `shared` and `gitlab` components, and runner
        image, the PR is deployed to.

        >>> K.promotion.component_deployments('anvilprod2')
        OrderedSet(['anvilprod'])

        >>> K.default.component_deployments('develop')
        OrderedSet(['dev', 'anvildev'])
        """
        return OrderedSet(map(label_name, self.target_deployments(target_branch)))

    def downstream_deployments(self, target_branch) -> AbstractSet[str]:
        return iif(target_branch == 'develop', OrderedSet(
            label_name(d)
            for b in self.promotion.target_branches
            for d in self.promotion.target_deployments(b).keys()
        ))

    def has_sandbox_for(self, target_branch: str) -> bool:
        return {None} != set(self.target_deployments(target_branch).values())

    def _labels_to_promote(self, deployments: AbstractSet[str]) -> AbstractSet[str]:
        return OrderedSet([
            'upgrade',
            'API',
            'deploy:shared',
            'deploy:gitlab',
            'deploy:runner',
            *iif(self is K.upgrade, ['backup:gitlab'], [
                *reindex_modifiers.keys(),
                *('reindex:' + d for d in deployments),
                'mirror:partial',
                *('mirror:' + d for d in deployments),
            ])
        ])

    def labels_to_promote_from_this_pr(self, target_branch: str) -> AbstractSet[str]:
        """
        The labels a lower PR contributes to the PR that promotes it.
        """
        return self._labels_to_promote(self.downstream_deployments(target_branch))

    def labels_to_promote_to_this_pr(self, target_branch: str) -> AbstractSet[str]:
        """
        The labels a promotion PR inherits from the PRs it promotes.
        """
        return OrderedSet(chain.from_iterable(
            k._labels_to_promote(self.affected_deployments(target_branch))
            for k in (K.upgrade, K.default)
        ))

    @property
    def needs_shared_deploy(self):
        return self not in (K.backport, K.hotfix)

    def shared_deploy_is_two_phase(self, _target_branch: str) -> bool:
        # All `shared` components are deployed in two-phases. The first phase,
        # prior to the merge, mirrors new images to ECR, while the second phase
        # removes any outdated images. This makes it possible to abandon the
        # merge in case the sandbox build fails. Furthermore, collocated
        # personal deployments would break if the old images were to be deleted
        # immediately. Note that even with two phases, personal deployments will
        # break after the second phase but the fix is simply to rebase any
        # feature branches and redeploy.
        return True

    def shared_deploy_target(self, target_branch: str) -> str:
        return 'apply' + iif(self.shared_deploy_is_two_phase(target_branch), '_keep_unused')


def main():
    path = Path(sys.argv[1])
    for k in K:
        try:
            t = k.targets_by_path[path]
        except KeyError:
            pass
        else:
            emit(k, t)


@cache
def label_name(deployment: str) -> str:
    """
    The name by which labels, such as `reindex:…`, and the components shared
    by the two instances of a deployment in blue-green mode, such as `shared`
    and `gitlab`, refer to the given deployment: the name of the alias if the
    deployment is such an instance, and its own name otherwise.

    >>> label_name('anvilprod1')
    'anvilprod'

    >>> label_name('prod')
    'prod'
    """
    alias = Deployment(deployment).alias
    return deployment if alias is None else alias.name


@cache
def deployment_env(deployment: str,
                   component: str | None = None
                   ) -> Mapping[str, str]:
    script = load_script('export_environment')
    if component is not None:
        deployment += '.' + component
    env, warning = script.load_env(deployment)
    assert warning is None, warning
    resolved_env = script.resolve_env(env)
    return script.filter_env(resolved_env)


def azul_domain_name(d):
    return deployment_env(d)['AZUL_DOMAIN_NAME']


def link(anchor: str, url: furl | str) -> str:
    if isinstance(url, furl):
        url = str(url)
    assert ']' not in anchor, anchor
    assert ')' not in url, url
    return f'[{anchor}]({url})'


def emit(k: K, t: T):
    """
    Emit the pull request template.

    :param k: the kind of pull request
    :param t:  the target of the pull request
    """

    def partial_reindex_alt(d: str, modifier: str) -> str:
        return f'or this PR is not labeled both `reindex:{label_name(d)}` and `{modifier}`'

    def full_reindex_alt(d: str) -> str:
        return (f'or this PR is not labeled `reindex:{label_name(d)}`, or carries any of the labels ' +
                join_grammatically(list(map(bq, reindex_modifiers)), last_joiner=' or '))

    def data_browser_pipelines(d: str) -> list[str]:
        return [
            ' '.join([
                'Restarted the Data Browser pipeline for the',
                link(
                    browser_site['branch'] + ' branch',
                    furl(f'https://gitlab.{azul_domain_name(d)}/ucsc/data-browser/-/pipelines/new',
                         args=dict(ref=browser_site['branch']))
                ),
                'on GitLab'
            ])
            for browser_site in
            json.loads(deployment_env(d)['azul_browser_sites']).values()
        ]

    blue_green_reindex_actions = [
        'Ran the `early_reindex` or `reindex` job in the GitLab pipeline for this PR',
        f'Checked for, triaged and possibly requeued messages in both fail queues in `{t.branch}`',
        f'Emptied fail queues in `{t.branch}`'
    ]

    shared_phase_two = iif(k.needs_shared_deploy and k.shared_deploy_is_two_phase(t.branch), [
        {
            'type': 'cli',
            'content': 'Ran ' + bq(
                f'_select {d}.shared && '
                f'make -C terraform/shared apply'
            ),
            'alt': 'or this PR is not labeled `deploy:shared`'
        }
        for d in k.component_deployments(t.branch)
    ])

    emit_checklist(
        [
            {
                'type': 'comment',
                'content': {
                    K.default: (
                        f'This is the PR template for regular PRs against {bq(t.branch)}. '
                        "Edit the URL in your browser's location bar, appending either " +
                        join_grammatically(
                            [f'`&template={f}`' for tt in K for f in tt.files if tt is not K.default],
                            joiner=', ',
                            last_joiner=' or '
                        ) +
                        ' to switch the template.'
                    ),
                    K.backport: f'This is the PR template for backport PRs against {bq(t.branch)}.',
                    K.upgrade: 'This is the PR template for upgrading Azul dependencies.',
                    K.hotfix: (
                        'This is the PR template for '
                        + t.procedure.qualify('hotfix PRs')
                        + f' against {bq(t.branch)}.'
                    ),
                    K.promotion: (
                        'This is the PR template for '
                        + t.procedure.qualify('promotion PR', article=True)
                        + f' against {bq(t.branch)}.'
                    )
                }[k]
            },
            {
                'type': 'p',
                'content': f'Linked {k.issues}: #0000'
            },
            {
                'type': 'h1',
                'content': 'Checklist'
            },
            {
                'type': 'h2',
                'label': 'A',
                'content': 'Author'
            },
            {
                'type': 'cli',
                'content': 'PR is assigned to the author'
            },
            {
                'type': 'cli',
                'content': 'Status of PR is *In progress*'
            },
            iif(k is K.default, {
                'type': 'cli',
                'content': 'PR is a draft'
            }),
            {
                'type': 'cli',
                'content': f'Target branch is `{t.branch}`'
            },
            {
                'type': 'cli',
                'content': 'Name of PR branch matches `' + {
                    K.default: 'issues/<GitHub handle of author>/<issue#>-<slug>',
                    K.promotion: f'promotions/yyyy-mm-dd-{t.branch}'
                                 + iif(t.procedure is P.blue_green, '-blue-green'),
                    K.hotfix: f'hotfixes/<GitHub handle of author>/<issue#>-<slug>-{t.branch}'
                              + iif(t.procedure is P.blue_green, '-blue-green'),
                    K.upgrade: 'upgrades/yyyy-mm-dd',
                    K.backport: 'backports/<7-digit SHA1 of most recent backported commit>'
                }[k] + '`'
            },
            {
                'type': 'cli',
                'content': {
                    K.default: 'PR is linked to all issues it (partially) resolves',
                    K.upgrade: 'PR is linked to the upgrade issue it resolves',
                    K.hotfix: 'PR is linked to the issue it hotfixes',
                    K.promotion: 'PR is linked to the promotion issue it resolves',
                    K.backport: 'PR is linked to the issues it backports'
                }[k]
            },
            {
                'type': 'cli',
                'content': f'Status of linked {k.issues} is ' + (
                    '*In progress*'
                    if k is not K.backport else
                    '*Stable*'
                )
            },
            iif(k is not K.backport, {
                'type': 'cli',
                'content': f'PR description links to linked {k.issues}'
            }),
            iif(k is K.promotion, {
                'type': 'cli',
                'content': 'Title of linked issue matches `Promotion yyyy-mm-dd`'
            }),
            {
                'type': 'cli',
                'content': {
                    k.default: 'PR title matches<footnote title/> that of a linked issue',
                    k.promotion: f'PR title starts with title of linked issue '
                                 f'followed by ` {t.branch}`',
                    k.hotfix: f'PR title is `Hotfix {t.branch}: ` '
                              f'followed by title of linked issue',
                    k.upgrade: 'PR title matches `Upgrade software dependencies yyyy-mm-dd`',
                    k.backport: 'PR title contains the 7-digit SHA1 of the backported commits'
                }[k],
                'alt': iif(k is k.default, "or comment in PR explains why they're different", None)
            },
            iif(k is not K.backport, {
                'type': 'cli',
                'content': f'PR title references {k.issues('all', 'the')} linked {k.issues}'
            }),
            iif(k is K.promotion, {
                'type': 'cli',
                'content': (
                    'Propagated the ' +
                    join_grammatically(list(map(bq, k.labels_to_promote_to_this_pr(t.branch)))) +
                    ' labels and associated notes from the PRs included in this promotion'
                ),
                'alt': 'or none of the promoted PRs include any of these labels'
            }),
            *(
                [
                    {
                        'type': 'cli',
                        'content': 'PR title references the issues relating to the backported commits'
                    },
                    {
                        'type': 'cli',
                        'content': 'PR title references the PRs that introduced the backported commits'
                    }
                ]
                if k is K.backport else
                []
            ),
            *iif(k is K.default, [
                {
                    'type': 'cli',
                    'content': 'For each linked issue, there is at least one commit whose title '
                               'references that issue'
                },
                {
                    'type': 'p',
                    'content': '<footnote title/> when the issue title describes a problem, the '
                               'corresponding PR title is `Fix: ` followed by the issue title'
                },
                {
                    'type': 'h2',
                    'label': 'B',
                    'content': 'Author (partiality)'
                },
                {
                    'type': 'cli',
                    'content': 'Added `p` tag to titles of partial commits'
                },
                {
                    'type': 'cli',
                    'content': 'This PR is labeled `partial`',
                    'alt': 'or completely resolves at least one of the linked issues'
                }
            ]),
            *iif(k in (K.default, K.promotion), [
                {
                    'type': 'h2',
                    'label': 'C',
                    'content': 'Author (reindex)'
                },
                iif(k is K.default, {
                    'type': 'cli',
                    'content': 'Added `r` tag to commit title',
                    'alt': 'or the changes introduced by this PR will not require reindexing of any deployment'
                }),
                *[
                    {
                        'type': 'cli',
                        'content': f'This PR is labeled `reindex:{label_name(d)}`',
                        'alt': f'or the changes introduced by it will not require reindexing of `{d}`'
                    }
                    for d in k.affected_deployments(t.branch)
                ],
                *[
                    {
                        'type': 'cli',
                        'content': (
                            f'This PR is labeled `{modifier}` ' +
                            f'and its description lists the {reference} in ' +
                            join_grammatically([
                                f'`{d}`' for d in k.affected_deployments(t.branch)
                            ])
                        ),
                        'alt': (
                            'or this PR does not require that, ' +
                            iif(len(k.affected_deployments(t.branch)) == 1,
                                'or is not labeled ',
                                'or carries none of the labels ') +
                            join_grammatically([
                                f'`reindex:{label_name(d)}`'
                                for d in k.affected_deployments(t.branch)
                            ])
                        )
                    }
                    for modifier, (action, reference) in reindex_modifiers.items()
                ],
                {
                    'type': 'h2',
                    'label': 'D',
                    'content': 'Author (mirror)'
                },
                *[
                    {
                        'type': 'cli',
                        'content': f'This PR is labeled `mirror:{label_name(d)}`',
                        'alt': f'or the changes introduced by it will not require mirroring of `{d}`'
                    }
                    for d in k.affected_deployments(t.branch)
                ],
                {
                    'type': 'cli',
                    'content': (
                        'This PR is labeled `mirror:partial` and ' +
                        'its description documents the specific mirroring procedure for ' +
                        join_grammatically([
                            f'`{d}`' for d in k.affected_deployments(t.branch)
                        ])
                    ),
                    'alt': (
                        'or requires a full mirroring ' +
                        iif(len(k.affected_deployments(t.branch)) == 1,
                            'or is not labeled',
                            'or carries none of the labels ') +
                        join_grammatically([
                            f'`mirror:{label_name(d)}`'
                            for d in k.affected_deployments(t.branch)
                        ])
                    )
                },
                *iif(k is K.default, [
                    {
                        'type': 'h2',
                        'label': 'E',
                        'content': 'Author (API changes)'
                    },
                    {
                        'type': 'cli',
                        'content': 'This PR and its linked issues are labeled `API`',
                        'alt': 'or this PR does not modify a REST API'
                    },
                    {
                        'type': 'cli',
                        'content': 'Added `a` (`A`) tag to commit title for backwards (in)compatible changes',
                        'alt': 'or this PR does not modify a REST API'
                    },
                    {
                        'type': 'cli',
                        'content': 'Updated REST API version number in `app.py`',
                        'alt': 'or this PR does not modify a REST API'
                    }
                ])
            ]),
            *iif(k not in (K.hotfix, K.backport), [
                {
                    'type': 'h2',
                    'label': 'F',
                    'content': 'Author (upgrading deployments)'
                },
                *iif(t.branch == 'develop', [
                    {
                        'type': 'cli',
                        'content': 'Ran `make docker_images.json` and committed the resulting changes',
                        'alt': 'or this PR does not modify `azul_docker_images`, '
                               'or any other variables referenced in the definition of that variable'
                    },
                    {
                        'type': 'cli',
                        'content': 'Documented upgrading of deployments in UPGRADING.rst',
                        'alt': 'or this PR does not require upgrading deployments'
                    },
                    {
                        'type': 'cli',
                        'content': 'Added `u` tag to commit title',
                        'alt': 'or this PR does not require upgrading deployments'
                    }
                ]),
                {
                    'type': 'cli',
                    'content': 'This PR is labeled `upgrade`',
                    'alt': 'or does not require upgrading deployments'
                },
                {
                    'type': 'cli',
                    'content': 'This PR is labeled `deploy:shared`',
                    'alt': 'or does not modify `docker_images.json`, and does not '
                           'require deploying the `shared` component for any other reason'
                },
                {
                    'type': 'cli',
                    'content': 'This PR is labeled `deploy:gitlab`',
                    'alt': 'or does not require deploying the `gitlab` component'
                },
                iif(k is K.upgrade, {
                    'type': 'cli',
                    'content': 'This PR is labeled `backup:gitlab`',
                }),
                {
                    'type': 'cli',
                    'content': 'This PR is labeled `deploy:runner`',
                    'alt': 'or does not require deploying the `runner` image'
                }
            ]),
            *iif(k in (K.default, K.hotfix), [
                {
                    'type': 'h2',
                    'label': 'G',
                    'content': 'Author (hotfixes)'
                },
                *(
                    [
                        {
                            'type': 'cli',
                            'content': 'Added `F` tag to main commit title',
                            'alt': 'or this PR does not include permanent fix for a temporary hotfix'
                        },
                        {
                            'type': 'cli',
                            'content': 'Reverted the temporary hotfixes for any linked issues',
                            'alt': 'or the none of the stable branches (' +
                                   join_grammatically(list(map(bq, K.promotion.target_branches))) +
                                   ') have temporary hotfixes for any of the issues linked to this PR'
                        }
                    ]
                    if k is K.default else
                    [
                        {
                            'type': 'cli',
                            'content': 'Added `h` tag to commit title',
                            'alt': 'or this PR does not include a temporary hotfix'
                        },
                        {
                            'type': 'cli',
                            'content': 'Added `H` tag to commit title',
                            'alt': 'or this PR does not include a permanent hotfix'
                        },
                        {
                            'type': 'cli',
                            'content': 'Added `hotfix` label to PR'
                        },
                        {
                            'type': 'cli',
                            'content': 'This PR is labeled `partial`',
                            'alt': 'or represents a permanent hotfix'
                        },
                        {
                            'type': 'cli',
                            'content': 'PR carries all applicable `reindex:…` , `mirror:…` and `deploy:…` labels of '
                                       'the preceding incomplete promotion or hotfix PR'
                        },
                        {
                            'type': 'cli',
                            'content': 'PR description contains all applicable notes from '
                                       'the preceding incomplete promotion or hotfix PR'
                        },

                    ]
                    if k is K.hotfix else
                    []
                ),
            ]),
            {
                'type': 'h2',
                'label': 'H',
                'content': 'Author (before every review)'
            },
            {
                'type': 'cli',
                'content': iif(k in (K.backport, K.promotion),
                               (
                                   f'PR branch is up to date (if not, merge `{t.branch}` '
                                   f'into PR branch to integrate upstream changes)'
                               ),
                               f'Rebased PR branch on `{t.branch}`, squashed fixups from prior reviews')
            },
            *iif(t.branch == 'develop' or k is K.hotfix, [
                {
                    'type': 'cli',
                    'content': 'Ran `make requirements_update`',
                    'alt': 'or this PR does not modify `pyproject.toml`'
                },
                {
                    'type': 'cli',
                    'content': 'Added `R` tag to commit title',
                    'alt': 'or this PR does not modify `uv.lock`'
                },
                {
                    'type': 'cli',
                    'content': 'This PR is labeled `reqs`',
                    'alt': 'or does not modify `uv.lock`'
                },
                iif(k is K.upgrade, {
                    'type': 'cli',
                    'content': 'Updated the `AL2023_release` variable in [gitlab.tf.json.template.py]'
                               '(../blob/develop/terraform/gitlab/gitlab.tf.json.template.py) to the '
                               'most recent [AL2023 release](../blob/develop/OPERATOR.rst#updating-'
                               'software-packages-via-release-version-upgrade-in-al2023-instances)',
                    'alt': 'or no update is available'
                }),
                iif(k not in (K.backport, K.hotfix), {
                    'type': 'cli',
                    'content': '`make integration_test` passes in personal deployment',
                    'alt': 'or this PR does not modify functionality that could affect the IT outcome'
                })
            ]),
            *iif(k is K.default, [
                {
                    'type': 'cli',
                    'content': 'PR is awaiting requested review from a peer'
                },
                {
                    'type': 'cli',
                    'content': 'Status of PR is *Review requested*'
                },
                {
                    'type': 'cli',
                    'content': 'PR is assigned to only the peer and the author'
                },
                {
                    'type': 'h2',
                    'label': 'J',
                    'content': 'Peer reviewer (after approval)'
                },
                {
                    'type': 'p',
                    'content': 'Note that after requesting changes, the PR '
                               'must be assigned to only the author.'
                },
                {
                    'type': 'cli',
                    'content': 'Actually approved the PR'
                },
            ]),
            {
                'type': 'cli',
                'content': 'PR is not a draft'
            },
            {
                'type': 'cli',
                'content': 'PR is awaiting requested review from system administrator'
            },
            {
                'type': 'cli',
                'content': 'Status of PR is *Review requested*'
            },
            {
                'type': 'cli',
                'content': 'PR is assigned to only the system administrator and the author'
            },
            {
                'type': 'h2',
                'label': 'K',
                'content': 'System administrator (after approval)'
            },
            {
                'type': 'cli',
                'content': 'Actually approved the PR'
            },
            iif(k is K.default, {
                'type': 'cli',
                'content': 'Labeled linked issues as `demo` or `no demo`'
            }),
            iif(k is K.upgrade, {
                'type': 'cli',
                'content': 'Labeled linked issue as `no demo`'
            }),
            iif(k is K.default, {
                'type': 'cli',
                'content': 'Commented on linked issues about demo expectations',
                'alt': 'or all linked issues are labeled `no demo`'
            }),
            iif(k is not K.upgrade, {
                'type': 'cli',
                'content': (
                    'Decided if PR can be labeled `no sandbox`'
                    if k.has_sandbox_for(t.branch) else
                    'Labeled PR as `no sandbox`'
                )
            }),
            iif(k not in (K.backport, K.promotion), {
                'type': 'cli',
                'content': 'A comment to this PR details the completed security design review',
            }),
            iif(k is not K.promotion, {
                'type': 'cli',
                'content': 'PR title is appropriate as title of merge commit'
            }),
            {
                'type': 'cli',
                'content': '`N reviews` label is accurate'
            },
            {
                'type': 'cli',
                'content': 'Status of PR is *Approved*'
            },
            {
                'type': 'cli',
                'content': 'PR is assigned to only the operator and the author'
            },
            {
                'type': 'h2',
                'label': 'L',
                'content': 'Operator'
            },
            # Only evaluate the items about the instances of a deployment in
            # blue-green mode if the PR is deployed to one
            *(
                [] if t.procedure is P.stand_alone else [
                    {
                        'type': 'cli',
                        'content': (
                            f'`{t.other_instance}` is live and `{t.this_instance}` is resting'
                            if t.procedure is P.blue_green else
                            f'`{t.this_instance}` is live and `{t.other_instance}` is resting'
                        )
                    },
                    iif(t.procedure is P.blue_green, {
                        'type': 'cli',
                        'content': f'The {k.name} can be finished before 5pm on Friday '
                                   f'or the weekday before the next UCSC holiday, '
                                   f'whichever comes first',
                        'alt': f'We want to avoid the cost of a second OpenSearch domain idling for '
                               f'more than eight hours. If the {k.name} has to span a weekend or '
                               f'holiday, it should be paused *before* <ref push:{t.this_instance}/>, '
                               f'the push to GitLab.'
                    }),
                    iif(t.procedure is P.in_place, {
                        'type': 'cli',
                        'content': f'This PR is not labeled `reindex:{t.alias}`, or carries any of '
                                   f'the labels `deindex:catalogs`, `deindex:sources` or `reindex:sources`, '
                                   f'but not `reindex:catalogs`',
                        'alt': 'otherwise, this PR must use the template for the blue-green procedure'
                    })
                ]
            ),
            *iif(k is K.default, [
                {
                    'type': 'cli',
                    'content': 'Checked `reindex:…` labels and `r` commit title tag'
                },
                {
                    'type': 'cli',
                    'content': 'Checked `mirror:…` labels'
                },
                {
                    'type': 'cli',
                    'content': 'Checked that demo expectations are clear',
                    'alt': 'or all linked issues are labeled `no demo`'
                }
            ]),
            iif(k not in (K.promotion, K.backport), {
                'type': 'cli',
                'content': f'Squashed PR branch and rebased onto `{t.branch}`'
            }),
            iif(k is not K.promotion, {
                'type': 'cli',
                'content': 'Sanity-checked history'
            }),
            {
                'type': 'cli',
                'content': 'Pushed PR branch to GitHub'
            },
            *iif(k.needs_shared_deploy, [
                {
                    'type': 'h2',
                    'label': 'M',
                    'content': 'Operator (deploy `.shared` and `.gitlab` components)'
                },
                *flatten([
                    [
                        {
                            'type': 'cli',
                            'content': 'Ran ' + bq(
                                f'_select {d}.shared && '
                                f'CI_COMMIT_REF_NAME={t.branch} '
                                f'make -C terraform/shared {k.shared_deploy_target(t.branch)}'
                            ),
                            'alt': 'or this PR is not labeled `deploy:shared`'
                        },
                        iif(k in (k.upgrade, k.promotion), {
                            'type': 'cli',
                            'content': 'Ran ' + bq(
                                f'_select {d}.gitlab && '
                                f'python scripts/create_gitlab_snapshot.py --no-restart'
                            ) + ' (see [operator manual](../blob/develop/OPERATOR.rst#backup-gitlab-volumes) '
                                'for details)',
                            'alt': 'or this PR is not labeled `backup:gitlab`'
                        }),
                        {
                            'type': 'cli',
                            'content': 'Ran ' + bq(
                                f'_select {d}.gitlab && '
                                f'CI_COMMIT_REF_NAME={t.branch} '
                                f'make -C terraform/gitlab apply'
                            ) + '(an error from _login_docker_gitlab is benign if the instance was stopped for backup)',
                            'alt': 'or this PR is not labeled `deploy:gitlab`'
                        }
                    ]
                    for d in k.component_deployments(t.branch)
                ]),
                {
                    'type': 'cli',
                    'content': 'Checked the items in the next section',
                    'alt': 'or this PR is labeled `deploy:gitlab`'
                },
                {
                    'type': 'cli',
                    'content': 'PR is assigned to only the system administrator and the author',
                    'alt': 'or this PR is not labeled `deploy:gitlab`'
                },
                {
                    'type': 'h2',
                    'label': 'N',
                    'content': 'System administrator (post-deploy of `.gitlab` component)'
                },
                *[
                    {
                        'type': 'cli',
                        'content': f'Background migrations for '
                                   f'[`{d}.gitlab`](https://gitlab.{azul_domain_name(d)}'
                                   f'/admin/background_migrations) are complete',
                        'alt': 'or this PR is not labeled `deploy:gitlab`'
                    }
                    for d in k.component_deployments(t.branch)
                ],
                {
                    'type': 'cli',
                    'content': 'PR is assigned to only the operator and the author',
                },
            ]),
            *iif(k not in (K.hotfix, K.backport), [
                {
                    'type': 'h2',
                    'label': 'P',
                    'content': 'Operator (deploy runner image)'
                },
                *[
                    {
                        'type': 'cli',
                        'content': 'Ran ' + bq(
                            f'_select {d}.gitlab && '
                            f'make -C terraform/gitlab/runner'
                        ),
                        'alt': 'or this PR is not labeled `deploy:runner`'
                    }
                    for d in k.component_deployments(t.branch)
                ]
            ]),
            *iif(k.has_sandbox_for(t.branch), [
                {
                    'type': 'h2',
                    'label': 'Q',
                    'content': 'Operator (sandbox build)'
                },
                {
                    'type': 'cli',
                    'content': 'Added `sandbox` label',
                    'alt': iif(k is K.upgrade, None, 'or PR is labeled `no sandbox`')
                }
            ]),
            # unzip() is used to interleave the steps for each deployment so
            # that first, step 1 is done for all deployments, then step 2
            # for all of them, and so on.
            *flatten(unzip(
                [
                    {
                        'type': 'cli',
                        'content': f'Pushed PR branch to GitLab `{d}`',
                        'alt': iif(k is K.upgrade, None, 'or PR is labeled `no sandbox`')
                    },
                    {
                        'type': 'cli',
                        'content': f'Build passes in `{s}` deployment',
                        'alt': iif(k is K.upgrade, None, 'or PR is labeled `no sandbox`')
                    },
                    {
                        'type': 'cli',
                        'content': f'Reviewed build logs for anomalies in `{s}` deployment',
                        'alt': iif(k is K.upgrade, None, 'or PR is labeled `no sandbox`')
                    },
                    iif(k not in (K.hotfix, K.backport), {
                        'type': 'cli',
                        'content': f'Applied upgrade instructions from UPGRADING.rst to `{s}`',
                        'alt': f'or this PR is not labeled `upgrade`, '
                               f'or upgrade instructions do not apply to `{s}`'
                    }),
                    *iif(k is not K.upgrade, [
                        *[
                            {
                                'type': 'cli',
                                'content': f'In `{s}`, {action}',
                                'alt': partial_reindex_alt(d, modifier)
                            } for modifier, (action, reference) in reindex_modifiers.items()
                        ],
                        {
                            'type': 'cli',
                            'content': f'Started full reindex in `{s}`',
                            'alt': full_reindex_alt(d)
                        },
                        {
                            'type': 'cli',
                            'content': f'Checked for failures in `{s}`',
                            'alt': f'or this PR is not labeled `reindex:{label_name(d)}`'
                        },
                        {
                            'type': 'cli',
                            'content': f'Started mirroring in `{s}`',
                            'alt': f'or this PR is not labeled `mirror:{label_name(d)}`'
                        },
                        {
                            'type': 'cli',
                            'content': f'Checked for failures in `{s}`',
                            'alt': f'or this PR is not labeled `mirror:{label_name(d)}`'
                        },
                    ])
                ]
                for i, (d, s) in enumerate(k.target_deployments(t.branch).items())
                if s is not None
            )),
            {
                'type': 'h2',
                'label': 'R',
                'content': 'Operator (merge the branch)'
            },
            {
                'type': 'cli',
                'content': 'All status checks passed and the PR is mergeable'
            },
            {
                'type': 'cli',
                'content': 'The title of the merge commit starts with the title of this PR'
            },
            {
                'type': 'cli',
                'content': 'Added PR # reference '
                           + iif(k is K.backport, '(to this PR) ')
                           + 'to merge commit title'
            },
            {
                'type': 'cli',
                'content': 'Collected commit title tags in merge commit title',
                'alt': iif(k is K.default,
                           'but only included `p` if the PR is also labeled `partial`',
                           'but excluded any `p` tags')
            },
            iif(k is K.upgrade,
                {
                    'type': 'cli',
                    'content': 'Closed related Dependabot PRs with a comment referencing the corresponding '
                               'commit in this PR',
                    'alt': 'or this PR does not include any such commits'
                }
                ),
            {
                'type': 'cli',
                'content': 'Pushed merge commit to GitHub'
            },
            {
                'type': 'cli',
                'content': f'Status of PR is '
                           f'*Merged {'lower' if t.branch == 'develop' else 'stable'}*'
            },
            iif(t.branch == 'develop' and k is not K.backport, {
                'type': 'cli',
                'content': 'Status of blocked issues is *Triage*',
                'alt': f'or no issues are blocked on the linked {k.issues}'
            }),
            {
                'type': 'h2',
                'label': 'S',
                'content': 'Operator (main build)'
            },
            *[
                {
                    'type': 'cli',
                    'content': f'Pushed merge commit to GitLab `{d}`',
                    'ref': f'push:{d}'
                }
                for d in k.target_deployments(t.branch)
            ],
            *flatten(
                [
                    {
                        'type': 'cli',
                        'content': f'Build passes on GitLab `{d}`'
                    },
                    {
                        'type': 'cli',
                        'content': f'Reviewed build logs for anomalies on GitLab `{d}`'
                    }
                ]
                for d, s in k.target_deployments(t.branch).items()
            ),
            *iif(k not in (K.hotfix, K.backport), [
                *[
                    {
                        'type': 'cli',
                        'content': f'Applied upgrade instructions from UPGRADING.rst to `{d}`',
                        'alt': f'or this PR is not labeled `upgrade`, '
                               f'or upgrade instructions do not apply to `{d}`'
                    }
                    for d in k.target_deployments(t.branch)
                ],
                iif(t.branch == 'develop', {
                    'type': 'cli',
                    'content': 'Notified developers to apply upgrade instructions '
                               'from UPGRADING.rst to their personal deployments',
                    'alt': 'or this PR is not labeled `upgrade`, '
                           'or upgrade instructions do not apply to personal deployments'
                })
            ]),
            *iif(t.procedure is not P.blue_green, shared_phase_two),
            {
                'type': 'cli',
                'content': 'Deleted PR branch from GitHub'
            },
            {
                'type': 'cli',
                'content': 'PR is assigned to only the operator'
            },
            *(
                {
                    'type': 'cli',
                    'content': f'Deleted PR branch from GitLab `{d}`'
                }
                for d, s in k.target_deployments(t.branch).items()
                if s is not None
            ),
            *(
                [
                    {
                        'type': 'cli',
                        'content': 'The status of each linked issue is ' + (
                            '*Lower* (*Triage*) if the PR resolves the issue completely (partially)'
                            if t.branch == 'develop' and k is not K.backport else
                            '*Stable*'
                        )
                    }
                ]
                if k is not K.promotion else
                [
                    {
                        'type': 'cli',
                        'content': 'Status of linked issue is *Stable*'
                    },
                    {
                        'type': 'cli',
                        'content': 'Status of promoted<footnote promoted/> PRs is *Merged stable*'
                    },
                    {
                        'type': 'cli',
                        'content': 'Status of promoted<footnote promoted/> issues is *Stable*'
                    },
                    {
                        'type': 'p',
                        'content': '<footnote promoted/> Promoted issues and PRs are referenced in '
                                   'the titles of the commits that the promotion branch introduces to '
                                   'the stable branch. Prior to the promotion, the status of promoted '
                                   'issues (PRs) is *Lower* (*Merged lower*). Promoted PRs in status '
                                   '*Done* do not need to be moved.'
                    }
                ]
            ),
            *iif(k in (K.default, K.hotfix, K.promotion), [
                {
                    'type': 'h2',
                    'label': 'T',
                    'content': 'Operator (reindex)'
                },
                *(
                    # A blue-green procedure always reindexes the instance that
                    # wakes from scratch
                    [
                        {
                            'type': 'cli',
                            'content': action
                        }
                        for action in blue_green_reindex_actions
                    ]
                    if t.procedure is P.blue_green else
                    # unzip() is used to interleave the steps for each deployment
                    # so that first, step 1 is done for all deployments, then
                    # step 2 for all of them, and so on.
                    flatten(unzip(
                        [
                            *[
                                {
                                    'type': 'cli',
                                    'content': f'In `{d}`, {action}',
                                    'alt': partial_reindex_alt(d, modifier)
                                } for modifier, (action, reference) in reindex_modifiers.items()
                            ],
                            # An instance in blue-green mode is only reindexed
                            # completely when it wakes
                            *iif(t.procedure is P.stand_alone, [
                                {
                                    'type': 'cli',
                                    'content': f'{action} in `{d}`',
                                    'alt': full_reindex_alt(d)
                                }
                                for action in [
                                    'Started full reindex',
                                    'Checked for, triaged and possibly requeued messages in both fail queues',
                                    'Emptied fail queues'
                                ]
                            ])
                        ]
                        for d, s in k.target_deployments(t.branch).items()
                    ))
                ),
                *iif(t.procedure is not P.blue_green, [
                    {
                        'type': 'cli',
                        'content': f'{action} in `{d}`, and it succeeded',
                        'alt': f'or this PR is not labeled `reindex:{label_name(d)}`'
                    }
                    for d, s in k.target_deployments(t.branch).items()
                    for action in [
                        *data_browser_pipelines(d),
                        *iif(t.procedure is P.stand_alone, [
                            'Restarted `deploy_browser` job in the GitLab pipeline for this PR'
                        ])
                    ]
                ]),
                # In blue-green mode, the `deploy_browser` job is manual
                iif(t.procedure is P.in_place, {
                    'type': 'cli',
                    'content': 'Ran the `deploy_browser` job in the GitLab pipeline for this PR, '
                               'and it succeeded'
                }),
                iif(k is K.hotfix, {
                    'type': 'cli',
                    'content': 'Created backport PR and linked to it in a comment on this PR'
                })
            ]),
            *iif(k in (K.default, K.hotfix, K.promotion), [
                {
                    'type': 'h2',
                    'label': 'U',
                    'content': 'Operator (mirroring)'
                },
                # unzip() is used to interleave the steps for each deployment so
                # that first, step 1 is done for all deployments, then step 2
                # for all of them, and so on.
                *flatten(unzip(
                    [
                        *[
                            {
                                'type': 'cli',
                                'content': f'{action} in `{d}`',
                                'alt': f'or this PR is not labelled `mirror:{label_name(d)}`'
                            }
                            for action in [
                                'Started mirroring',
                                'Checked for, triaged and possibly requeued messages in mirror fail queue',
                                'Emptied mirror fail queue'
                            ]
                        ]
                    ]
                    for d, s in k.target_deployments(t.branch).items()
                ))
            ]),
            *(
                [
                    {
                        'type': 'h2',
                        'label': 'X',
                        'content': 'Operator (go live)'
                    },
                    *[
                        {
                            'type': 'cli',
                            'content': f'{action}, and it succeeded'
                        }
                        for action in [
                            'Ran the `go_live` job in the GitLab pipeline for this PR',
                            'Ran the `deploy_browser` job in the GitLab pipeline for this PR',
                            *data_browser_pipelines(t.branch)
                        ]
                    ],
                    {
                        'type': 'h2',
                        'label': 'Y',
                        'content': 'Operator (QC period and rest)'
                    },
                    {
                        'type': 'p',
                        'content': f'To roll back during the QC period, run the `go_live` and '
                                   f'`deploy_browser` jobs in the latest GitLab pipeline for `{t.other_instance}`.'
                    },
                    *[
                        {
                            'type': 'cli',
                            'content': content
                        }
                        for content in [
                            f'Responses to requests made at the floating names carry '
                            f'`X-Azul-Deployment: {t.this_instance}`',
                            'No alarm fired, the alarm for `5xx` responses in particular',
                            'The Data Browser works, for its default catalog and its main pages',
                            'Manifests in the common formats can be generated through the floating names',
                            f'For catalogs that this PR does not change, the responses to `/index/summary` '
                            f'at the canonical names of `{t.this_instance}` and `{t.other_instance}` match',
                            'At least one hour has passed since the `go_live` job succeeded',
                            f'Ran the `rest` job in the latest GitLab pipeline for `{t.other_instance}`, no later '
                            f'than one day after the `go_live` job, and it succeeded'
                        ]
                    ],
                    *shared_phase_two
                ]
                if t.procedure is P.blue_green else
                []
            ),
            {
                'type': 'h2',
                'label': 'V',
                'content': 'Operator'
            },
            *iif(k is K.upgrade, [
                {
                    'type': 'cli',
                    'content': 'At least 24 hours have passed since `anvildev.shared` was last deployed'
                },
                {
                    'type': 'cli',
                    'content': 'Ran `scripts/export_inspector_findings.py` against `anvildev`, imported results '
                               'to [Google Sheet](https://docs.google.com/spreadsheets/d/'
                               '1RWF7g5wRKWPGovLw4jpJGX_XMi8aWLXLOvvE5rxqgH8) and posted screenshot of '
                               'relevant<footnote relevant/> findings as a comment on the linked issue.'
                }
            ]),
            *iif(t.branch == 'develop' and k is not K.backport, [
                *[
                    {
                        'type': 'cli',
                        'content': (
                            f'There is a promotion PR to `{d}` that includes these changes'
                        ),
                        'alt': 'or this PR carries none of the labels ' +
                               join_grammatically(list(map(bq, k.labels_to_promote_from_this_pr(t.branch))),
                                                  last_joiner=' or ')
                    } for d in k.downstream_deployments(t.branch)
                ],
                {
                    'type': 'cli',
                    'content': (
                        'Propagated the labels ' +
                        join_grammatically(list(map(bq, k.labels_to_promote_from_this_pr(t.branch)))) +
                        ' to any open promotion PRs'
                    ),
                    'alt': 'or this PR carries none of these labels, or is not included in an open promotion PR'
                },
                {
                    'type': 'cli',
                    'content': (
                        'Propagated any specific instructions related to those labels, '
                        'from the description of this PR to that of any open promotion PRs'
                    ),
                    'alt': 'or this PR carries none of those labels, or is not included in an open promotion PR'
                }
            ]),
            {
                'type': 'cli',
                'content': 'PR is assigned to '
                           + iif(k in (K.upgrade, K.promotion), 'only the system administrator', 'no one')
            },
            iif(k is K.upgrade, {
                'type': 'p',
                'content': '<footnote relevant/>A relevant finding is a high or critical vulnerability in an image '
                           'that is used within the security boundary. Images not used within the boundary '
                           'are tracked in `azul.docker_images` under a key starting with `_`.'
            }),
            *iif(k in (K.upgrade, K.promotion), [
                {
                    'type': 'h2',
                    'label': 'W',
                    'content': 'System administrator'
                },
                iif(k is K.upgrade, {
                    'type': 'cli',
                    'content': 'No currently reported vulnerability requires immediate attention'
                }),
                *[
                    {
                        'type': 'cli',
                        'content': f'Removed unused image tags from [{name} image on DockerHub]({url}/tags)',
                        'alt': 'or this promotion does not alter references to that image'
                    }
                    for name, url in custom_images.items()
                    if k is K.promotion
                ],
                {
                    'type': 'cli',
                    'content': 'PR is assigned to no one'
                },
            ]),
            {
                'type': 'h1',
                'content': 'Shorthand for review comments'
            },
            {
                'type': 'li',
                'content': '`L` line is too long'
            },
            {
                'type': 'li',
                'content': '`W` line wrapping is wrong'
            },
            {
                'type': 'li',
                'content': '`Q` bad quotes'
            },
            {
                'type': 'li',
                'content': '`F` other formatting problem'
            }
        ]
    )


if __name__ == '__main__':
    main()
